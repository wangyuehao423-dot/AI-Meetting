package com.example.interview.ai;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.example.interview.application.FollowUpRepository;
import com.example.interview.application.FollowUpView;
import com.example.interview.infrastructure.mysql.AnswerEntity;
import com.example.interview.infrastructure.mysql.AnswerEntityMapper;
import com.example.interview.infrastructure.mysql.QuestionEntity;
import com.example.interview.infrastructure.mysql.QuestionMapper;
import org.bsc.langgraph4j.CompileConfig;
import org.bsc.langgraph4j.CompiledGraph;
import org.bsc.langgraph4j.GraphStateException;
import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.StateGraph;
import org.bsc.langgraph4j.action.NodeAction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.bsc.langgraph4j.GraphDefinition.END;
import static org.bsc.langgraph4j.GraphDefinition.START;
import static org.bsc.langgraph4j.action.AsyncEdgeAction.edge_async;
import static org.bsc.langgraph4j.action.AsyncNodeAction.node_async;

/**
 * 追问生成状态图。
 *
 * <p>这张图替代了原来的 LiteFlow 三条串行链。换掉的不是「写在哪」，而是「能不能回退」：
 * 原链条是 {@code THEN(加载, 生成, 落库)}，一次跑到底，模型吐出什么就存什么；
 * 这里在生成和落库之间插了一道质量闸门，不合格就换角度重写，重写次数用尽才降级。
 *
 * <pre>
 * START → loadContext ─┬─(这道题已有追问)→ END
 *                      └─(没有)→ selectStrategy → generate → qualityGate ─┬─(合格)→ persist → END
 *                                        ↑                                 ├─(不合格，还有次数)→ generate
 *                                        └─────────────────────────────────┘
 *                                                                          └─(次数用尽)→ fallback → persist
 * </pre>
 *
 * <p>三个设计取舍，面试时值得讲：
 * <ol>
 *   <li><b>幂等前置到图的第一条边</b>：MQ 重投时若追问已落库，直接 END，
 *       一次模型调用都不花。原来的链条靠 {@code insertIfAbsent} 兜住重复写，
 *       但模型已经白调了一遍——追问是整条链路里最贵的一步。</li>
 *   <li><b>闸门判的是「像不像追问」，不是「好不好」</b>：判断质量要再调一次模型，
 *       成本翻倍且不稳定；这里只用三个廉价信号——空、过短、与原题字面重合度过高
 *       （重合度高说明模型把原题复述了一遍，那是重问不是追问）。</li>
 *   <li><b>降级一定产出内容</b>：降级节点的职责是「用最保守的口径再问一次」，
 *       拿不到内容才抛异常让消费者重试。追问是加分项，不能因为它失败把面试卡住。</li>
 * </ol>
 *
 * <p><b>为什么没上检查点（checkpoint）</b>：框架的检查点是给「中断—恢复」用的，
 * 只有图在某个节点被 interrupt 停下、或跨进程续跑时才产生收益。我实测过
 * {@code MemorySaver} + 同一 threadId 重复 invoke：节点照样全部重跑（生成节点被调了两次），
 * 它并不会「已完成就跳过」。所以重复投递的幂等不能指望它，而要靠第一条边读库判断
 * 「这道题是不是已经有追问了」——这一步在 loadContext 里，一次索引查询，比任何缓存都准。
 * 有实测结论再决定要不要加，好过挂一个看起来很专业但不起作用的配置。
 */
@Component
public class FollowUpGraph {

    private static final Logger log = LoggerFactory.getLogger(FollowUpGraph.class);

    /** 最多生成几版（含首版）。第 2 版还不够就降级，不再重试。 */
    private static final int MAX_ATTEMPTS = 2;

    /** 追问正文低于这个字数基本是模型的残句，不算有效追问。 */
    private static final int MIN_LENGTH = 8;

    /** 与原题的字面重合度超过这个值，判定为「把原题复述了一遍」。 */
    private static final double MAX_TITLE_OVERLAP = 0.75;

    private final QuestionMapper questions;
    private final AnswerEntityMapper answers;
    private final FollowUpRepository followUps;
    private final InterviewAiFacade ai;
    private final FollowUpDecisionService decisions;
    private final CompiledGraph<FollowUpState> graph;

    public FollowUpGraph(QuestionMapper questions,
                         AnswerEntityMapper answers,
                         FollowUpRepository followUps,
                         InterviewAiFacade ai,
                         FollowUpDecisionService decisions) {
        this.questions = questions;
        this.answers = answers;
        this.followUps = followUps;
        this.ai = ai;
        this.decisions = decisions;
        this.graph = build();
    }

    private CompiledGraph<FollowUpState> build() {
        try {
            StateGraph<FollowUpState> stateGraph = new StateGraph<>(FollowUpState.channels(), FollowUpState::new)
                    .addNode("loadContext", node_async(loadContext()))
                    .addNode("selectStrategy", node_async(selectStrategy()))
                    .addNode("generate", node_async(generate()))
                    .addNode("qualityGate", node_async(qualityGate()))
                    .addNode("fallback", node_async(fallback()))
                    .addNode("persist", node_async(persist()))
                    .addEdge(START, "loadContext")
                    .addConditionalEdges("loadContext", edge_async(FollowUpState::decision), Map.of(
                            FollowUpState.GO_SKIP, END,
                            FollowUpState.GO_STRATEGY, "selectStrategy"))
                    .addEdge("selectStrategy", "generate")
                    .addEdge("generate", "qualityGate")
                    .addConditionalEdges("qualityGate", edge_async(FollowUpState::decision), Map.of(
                            FollowUpState.GO_ACCEPT, "persist",
                            FollowUpState.GO_RETRY, "generate",
                            FollowUpState.GO_FALLBACK, "fallback"))
                    .addEdge("fallback", "persist")
                    .addEdge("persist", END);

            return stateGraph.compile(CompileConfig.builder()
                    // 最坏路径：loadContext + selectStrategy + generate×2 + gate×2 + fallback + persist = 8 个节点。
                    // 留到 16 是为了不因为多加一个节点就撞上上限。
                    .recursionLimit(16)
                    .build());
        } catch (GraphStateException e) {
            throw new IllegalStateException("构建追问状态图失败", e);
        }
    }

    /**
     * 跑一次追问生成。
     *
     * <p>重复投递是安全的，但不是靠检查点：loadContext 会先查这道题有没有追问，
     * 有就直接 END，一次模型调用都不花。
     *
     * @return 最终落库（或已存在）的追问正文
     */
    public String generate(UUID sessionId, UUID questionId, int score) {
        Map<String, Object> init = new HashMap<>();
        // UUID 存成字符串：通道默认值不能为 null（框架收集 schema 时会 NPE），
        // 统一用空串占位，State 的取值方法负责转回 UUID。
        init.put(FollowUpState.SESSION_ID, sessionId == null ? "" : sessionId.toString());
        init.put(FollowUpState.QUESTION_ID, questionId == null ? "" : questionId.toString());
        init.put(FollowUpState.SCORE, score);

        // threadId 仍然给：它只用于日志与并发区分，不产生「跳过已完成节点」的效果。
        FollowUpState finalState = graph
                .invoke(init, RunnableConfig.builder()
                        .threadId(sessionId + ":" + questionId)
                        .build())
                .orElseThrow(() -> new IllegalStateException("追问状态图未产出终态"));

        String content = finalState.draft();
        if (content == null || content.isBlank()) {
            throw new IllegalStateException("追问正文为空");
        }
        return content;
    }

    // ---------------------------------------------------------------- 节点

    /**
     * 加载节点：原题、最近一次作答、是否已有追问。
     *
     * <p>「是否已有追问」是这张图的第一道分叉，也是 MQ 重投时最省事的一条路：
     * 已经生成过就直接结束，连策略都不用选。
     */
    private NodeAction<FollowUpState> loadContext() {
        return state -> {
            // 用 lambdaQuery 显式 eq 到 id 列、参数按字符串传：题目表主键 id 是 varchar，
            // 直接把 UUID 丢给 selectById 会被 MyBatis 当成 bean 反射取 id 属性，
            // 抛 "no getter for property named 'id' in 'class java.util.UUID'"。
            QuestionEntity question = questions.selectOne(
                    Wrappers.<QuestionEntity>lambdaQuery()
                            .eq(QuestionEntity::getId, state.questionId().toString()));
            if (question == null) {
                // 题目不存在是数据问题，重试一万次也一样，直接抛出终止。
                throw new IllegalStateException("question not found: " + state.questionId());
            }

            AnswerEntity latest = answers.selectOne(
                    Wrappers.<AnswerEntity>lambdaQuery()
                            .eq(AnswerEntity::getSessionId, state.sessionId().toString())
                            .eq(AnswerEntity::getQuestionId, state.questionId().toString())
                            .orderByDesc(AnswerEntity::getId)
                            .last("limit 1"));

            FollowUpView existing = followUps.find(state.sessionId(), state.questionId());
            String existingContent = existing == null || existing.content() == null
                    ? "" : existing.content();

            Map<String, Object> update = new LinkedHashMap<>();
            update.put(FollowUpState.QUESTION_TITLE, question.getContent() == null ? "" : question.getContent());
            update.put(FollowUpState.ANSWER, latest == null || latest.getAnswer() == null
                    ? "" : latest.getAnswer());
            update.put(FollowUpState.EXISTING, existingContent);
            update.put(FollowUpState.DRAFT, existingContent);
            update.put(FollowUpState.DECISION, existingContent.isEmpty()
                    ? FollowUpState.GO_STRATEGY : FollowUpState.GO_SKIP);
            return update;
        };
    }

    /** 策略节点：分数 → 追问深度。等级与目标都要落库和拼提示词，所以在这里一次算好。 */
    private NodeAction<FollowUpState> selectStrategy() {
        return state -> {
            FollowUpDecisionService.FollowUpPlan plan = decisions.decide(state.score());
            Map<String, Object> update = new LinkedHashMap<>();
            update.put(FollowUpState.STRATEGY, plan.strategy().name());
            update.put(FollowUpState.LEVEL, plan.level());
            update.put(FollowUpState.OBJECTIVE, plan.objective());
            return update;
        };
    }

    /**
     * 生成节点：按策略拼口径，按轮次调整。
     *
     * <p>重试轮不能「把同一句话再问一遍」——那样得到的是同一版内容，不叫重试。
     * 所以第二轮换的是角度：明确告诉模型上一版为什么不合格。
     */
    private NodeAction<FollowUpState> generate() {
        return state -> {
            String directive = directiveOf(state.strategy(), state.attempts());
            String content = ai.generateFollowUpText(
                    state.sessionId(),
                    state.questionId(),
                    state.score(),
                    state.level(),
                    state.objective(),
                    state.questionTitle(),
                    state.answer(),
                    directive);

            Map<String, Object> update = new LinkedHashMap<>();
            update.put(FollowUpState.DRAFT, content == null ? "" : content.strip());
            update.put(FollowUpState.ATTEMPTS, state.attempts() + 1);
            return update;
        };
    }

    /**
     * 质量闸门：只判「这版能不能用」，不改内容。
     *
     * <p>三个判据都是从便宜到贵排的，且都不需要额外模型调用：
     * 空 → 过短 → 与原题字面重合度过高。重合度用汉字 bigram 的 Jaccard 相似度
     * （bigram：把相邻两个字切成一片，比单个字更能反映短语结构），
     * 超过阈值说明模型把原题复述了一遍，那是重问不是追问。
     */
    private NodeAction<FollowUpState> qualityGate() {
        return state -> {
            String draft = state.draft() == null ? "" : state.draft().strip();
            boolean exhausted = state.attempts() >= MAX_ATTEMPTS;

            String reason = null;
            if (draft.isEmpty()) {
                reason = "生成结果为空";
            } else if (draft.length() < MIN_LENGTH) {
                reason = "生成结果过短（" + draft.length() + " 字）";
            } else if (overlap(draft, state.questionTitle()) > MAX_TITLE_OVERLAP) {
                reason = "与原题字面重合度过高，等于把原题重问了一遍";
            }

            String decision;
            if (reason == null) {
                decision = FollowUpState.GO_ACCEPT;
            } else if (exhausted) {
                log.warn("追问连续 {} 版不合格（{}），转入降级：sessionId={}, questionId={}",
                        state.attempts(), reason, state.sessionId(), state.questionId());
                decision = FollowUpState.GO_FALLBACK;
            } else {
                log.info("追问第 {} 版不合格（{}），换角度重写：questionId={}",
                        state.attempts(), reason, state.questionId());
                decision = FollowUpState.GO_RETRY;
            }
            return Map.of(FollowUpState.DECISION, decision);
        };
    }

    /**
     * 降级节点：重写次数用尽后，用最保守的口径再要一次。
     *
     * <p>为什么不是「直接把最后一版存了」：不合格的那版可能就是把原题复述了一遍，
     * 存下去等于给候选人出一道重复题。降级换的是「先确认概念」这种最不容易跑偏的口径，
     * 内容质量可能一般，但至少是一个真问题。
     */
    private NodeAction<FollowUpState> fallback() {
        return state -> {
            String content = ai.generateFollowUpText(
                    state.sessionId(),
                    state.questionId(),
                    0,                                  // 按最低分档要口径，只要概念确认
                    "基础追问",
                    "先请候选人用自己的话复述这道题涉及的核心概念",
                    state.questionTitle(),
                    state.answer(),
                    "降级口径：只问一个最基础的概念确认问题，一句话，不超过 40 字；"
                            + "不要复述原题，不要追问实现细节。");
            Map<String, Object> update = new LinkedHashMap<>();
            update.put(FollowUpState.DRAFT, content == null ? "" : content.strip());
            update.put(FollowUpState.LEVEL, "基础追问");
            update.put(FollowUpState.ATTEMPTS, state.attempts() + 1);
            return update;
        };
    }

    /**
     * 落库节点。
     *
     * <p>用 {@code insertIfAbsent} 而不是 insert：并发的另一个消费者可能已经写进去了，
     * 这一版就该丢弃而不是覆盖——先写进去的那一版已经给候选人看过了。
     */
    private NodeAction<FollowUpState> persist() {
        return state -> {
            String content = state.draft() == null ? "" : state.draft().strip();
            if (content.isEmpty()) {
                throw new IllegalStateException("追问正文为空，无法落库");
            }
            followUps.insertIfAbsent(state.sessionId(), state.questionId(), content, state.level());
            return Map.of(FollowUpState.PERSISTED, true);
        };
    }

    // ---------------------------------------------------------------- 辅助

    /**
     * 追问口径：策略决定「问多深」，轮次决定「换什么角度」。
     *
     * <p>第 2 版的口径里明确写了「上一版不合格的原因」不重复——这是重试唯一有意义的形式。
     */
    private static String directiveOf(String strategy, int attempt) {
        String base = switch (strategy == null ? "NORMAL" : strategy) {
            case "BASIC" -> "基础追问：先确认概念定义，再拆核心原理，最后要最小可运行例子；"
                    + "语气耐心、逐步解释，不预设候选人已经掌握。";
            case "DEEP" -> "深度追问：挖边界条件、性能取舍、故障恢复与架构决策；"
                    + "追问要有阶梯感，从候选人的回答逐层加深。";
            default -> "常规追问：补实现细节、排障过程和验证方式；默认候选人已掌握基础，"
                    + "追问不放水也别突然拔高。";
        };
        if (attempt == 0) {
            return base;
        }
        return base + "【重写要求】上一版不合格，多半是把原题换了个说法重问了一遍。"
                + "这一版必须换角度：抓住候选人作答里没展开的那一点往下问，"
                + "并在句子里带上候选人用过的具体术语，让人一眼看出这是追问而不是重问。";
    }

    /**
     * 汉字 bigram 的 Jaccard 相似度（交集 / 并集）。
     *
     * <p>非汉字（标点、空格、字母数字）先剔除再切 bigram，避免标点把短句的相似度拉高。
     * 任一侧不足 2 个字时退化成单字集合比较。
     */
    static double overlap(String a, String b) {
        Set<String> left = bigrams(a);
        Set<String> right = bigrams(b);
        if (left.isEmpty() || right.isEmpty()) {
            return 0.0;
        }
        Set<String> intersection = new HashSet<>(left);
        intersection.retainAll(right);
        Set<String> union = new HashSet<>(left);
        union.addAll(right);
        return union.isEmpty() ? 0.0 : (double) intersection.size() / union.size();
    }

    private static Set<String> bigrams(String text) {
        Set<String> grams = new HashSet<>();
        if (text == null) {
            return grams;
        }
        String cleaned = text.replaceAll("[^\\u4e00-\\u9fa5a-zA-Z0-9]", "");
        if (cleaned.length() < 2) {
            if (!cleaned.isEmpty()) {
                grams.add(cleaned);
            }
            return grams;
        }
        for (int i = 0; i + 1 < cleaned.length(); i++) {
            grams.add(cleaned.substring(i, i + 2));
        }
        return grams;
    }
}
