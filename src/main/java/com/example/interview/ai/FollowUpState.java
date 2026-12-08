package com.example.interview.ai;

import org.bsc.langgraph4j.state.AgentState;
import org.bsc.langgraph4j.state.Channel;
import org.bsc.langgraph4j.state.Channels;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * 追问状态图的 State。
 *
 * <p>字段本身就是控制流：节点往里写，条件边读它决定下一步。
 * 一次追问「要不要生成、生成几版、这一版能不能用、要不要跳过落库」全部由这些字段表达。
 *
 * <p>字段分四类：
 * <ul>
 *   <li><b>入参</b>：sessionId、questionId、score——调用方给的，图里不改；</li>
 *   <li><b>加载</b>：questionTitle、answer、existing——从库里读到的原题、作答、已有追问；</li>
 *   <li><b>策略</b>：strategy（BASIC/NORMAL/DEEP）、level、objective——由分数派生；</li>
 *   <li><b>过程与产出</b>：draft（当前这版追问正文）、attempts（已生成几版）、
 *       decision（条件边依据）、persisted（是否已落库）。</li>
 * </ul>
 */
public class FollowUpState extends AgentState {

    public static final String SESSION_ID = "sessionId";
    public static final String QUESTION_ID = "questionId";
    public static final String SCORE = "score";

    public static final String QUESTION_TITLE = "questionTitle";
    public static final String ANSWER = "answer";
    public static final String EXISTING = "existing";

    public static final String STRATEGY = "strategy";
    public static final String LEVEL = "level";
    public static final String OBJECTIVE = "objective";

    public static final String DRAFT = "draft";
    public static final String ATTEMPTS = "attempts";
    public static final String DECISION = "decision";
    public static final String PERSISTED = "persisted";

    /** 条件边取值。 */
    public static final String GO_SKIP = "skip";          // 已有追问，直接收工
    public static final String GO_STRATEGY = "strategy";  // 没有追问，进入策略选择
    public static final String GO_ACCEPT = "accept";      // 这版能用，去落库
    public static final String GO_RETRY = "retry";        // 这版不行，换角度重写
    public static final String GO_FALLBACK = "fallback";  // 重写次数用尽，退到最保守口径

    public FollowUpState(Map<String, Object> init) {
        super(init);
    }

    /**
     * 通道声明。
     *
     * <p>全部用 {@code base}（覆盖写）：重试时 draft 必须整体替换，
     * attempts 也要能自增后写回；这张图里没有任何需要「追加」语义的字段。
     */
    public static Map<String, Channel<?>> channels() {
        Map<String, Channel<?>> channels = new LinkedHashMap<>();
        // 注意：通道默认值不能为 null。框架在每次 invoke 时会把 schema 收集成
        // 不可变 Map（Collectors.toUnmodifiableMap），value 为 null 直接 NPE。
        // 所以这两个 UUID 以字符串存放、默认空串，取值时再转回 UUID。
        channels.put(SESSION_ID, Channels.base(() -> ""));
        channels.put(QUESTION_ID, Channels.base(() -> ""));
        channels.put(SCORE, Channels.base(() -> 0));
        channels.put(QUESTION_TITLE, Channels.base(() -> ""));
        channels.put(ANSWER, Channels.base(() -> ""));
        channels.put(EXISTING, Channels.base(() -> ""));
        channels.put(STRATEGY, Channels.base(() -> "NORMAL"));
        channels.put(LEVEL, Channels.base(() -> "常规追问"));
        channels.put(OBJECTIVE, Channels.base(() -> ""));
        channels.put(DRAFT, Channels.base(() -> ""));
        channels.put(ATTEMPTS, Channels.base(() -> 0));
        channels.put(DECISION, Channels.base(() -> ""));
        channels.put(PERSISTED, Channels.base(() -> false));
        return channels;
    }

    public UUID sessionId() {
        String raw = value(SESSION_ID, "");
        return raw == null || raw.isEmpty() ? null : UUID.fromString(raw);
    }

    public UUID questionId() {
        String raw = value(QUESTION_ID, "");
        return raw == null || raw.isEmpty() ? null : UUID.fromString(raw);
    }

    public int score() {
        return value(SCORE, 0);
    }

    public String questionTitle() {
        return value(QUESTION_TITLE, "");
    }

    public String answer() {
        return value(ANSWER, "");
    }

    public String existing() {
        return value(EXISTING, "");
    }

    public String strategy() {
        return value(STRATEGY, "NORMAL");
    }

    public String level() {
        return value(LEVEL, "常规追问");
    }

    public String objective() {
        return value(OBJECTIVE, "");
    }

    public String draft() {
        return value(DRAFT, "");
    }

    public int attempts() {
        return value(ATTEMPTS, 0);
    }

    public String decision() {
        return value(DECISION, "");
    }

    public boolean persisted() {
        return value(PERSISTED, false);
    }
}
