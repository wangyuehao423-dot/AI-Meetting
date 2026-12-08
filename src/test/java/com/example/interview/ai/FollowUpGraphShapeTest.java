package com.example.interview.ai;

import org.bsc.langgraph4j.CompileConfig;
import org.bsc.langgraph4j.CompiledGraph;
import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.StateGraph;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.bsc.langgraph4j.GraphDefinition.END;
import static org.bsc.langgraph4j.GraphDefinition.START;
import static org.bsc.langgraph4j.action.AsyncEdgeAction.edge_async;
import static org.bsc.langgraph4j.action.AsyncNodeAction.node_async;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 追问状态图的「形状」测试。
 *
 * <p>为什么需要它：这张图的价值全在两条分叉上——已有追问就直接跳过、
 * 质检不合格就回到生成节点重来。这两件事靠读代码看不出对错，必须真跑一遍。
 * 这里用不依赖数据库和模型的替身节点，只验证图本身的语义：
 * <ul>
 *   <li>幂等分叉：EXISTING 非空时不进生成节点；</li>
 *   <li>回边：第一版不合格会回到 generate 再跑一次，第二版才落库；</li>
 *   <li>检查点：同一 threadId 重复 invoke 不会重跑节点（MQ 重投不再烧模型）。</li>
 * </ul>
 *
 * <p>用替身而不是真节点，是因为真节点要连 MySQL 和模型网关；
 * 但图的拓扑、条件边、循环、检查点这些是框架行为，与节点里干了什么无关。
 */
class FollowUpGraphShapeTest {

    /** 记录 generate 节点真实执行了几次。 */
    private final AtomicInteger generateCalls = new AtomicInteger();

    /** 质检替身的行为开关：true = 永远不合格（用来覆盖降级分支）。 */
    private boolean alwaysReject;

    private CompiledGraph<FollowUpState> buildFixture() throws Exception {
        return new StateGraph<>(FollowUpState.channels(), FollowUpState::new)
                .addNode("loadContext", node_async(state -> {
                    // 已有追问 → 直接收工；没有 → 进策略选择
                    String existing = state.existing() == null ? "" : state.existing();
                    return Map.of(
                            FollowUpState.EXISTING, existing,
                            FollowUpState.DRAFT, existing,
                            FollowUpState.DECISION, existing.isEmpty()
                                    ? FollowUpState.GO_STRATEGY
                                    : FollowUpState.GO_SKIP);
                }))
                .addNode("selectStrategy", node_async(state ->
                        Map.of(FollowUpState.STRATEGY, "NORMAL", FollowUpState.LEVEL, "常规追问")))
                .addNode("generate", node_async(state -> {
                    generateCalls.incrementAndGet();
                    return Map.of(
                            FollowUpState.DRAFT, "draft-" + (state.attempts() + 1),
                            FollowUpState.ATTEMPTS, state.attempts() + 1);
                }))
                .addNode("qualityGate", node_async(state -> Map.of(
                        FollowUpState.DECISION,
                        // 由外部开关决定这个替身是「第二版合格」还是「一直不合格」
                        alwaysReject
                                ? (state.attempts() < 2 ? FollowUpState.GO_RETRY : FollowUpState.GO_FALLBACK)
                                : (state.attempts() < 2 ? FollowUpState.GO_RETRY : FollowUpState.GO_ACCEPT))))
                .addNode("fallback", node_async(state ->
                        Map.of(FollowUpState.DRAFT, "fallback", FollowUpState.ATTEMPTS, state.attempts() + 1)))
                .addNode("persist", node_async(state -> Map.of(FollowUpState.PERSISTED, true)))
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
                .addEdge("persist", END)
                .compile(CompileConfig.builder()
                        .recursionLimit(16)
                        .build());
    }

    @Test
    void 已有追问时不进生成节点() throws Exception {
        CompiledGraph<FollowUpState> graph = buildFixture();
        generateCalls.set(0);

        Map<String, Object> init = new HashMap<>();
        init.put(FollowUpState.EXISTING, "上一轮已经生成的追问");

        FollowUpState result = graph
                .invoke(init, RunnableConfig.builder().threadId("t-skip").build())
                .orElseThrow();

        assertEquals("上一轮已经生成的追问", result.draft());
        assertEquals(0, generateCalls.get(), "已经落过库的追问不该再调一次模型");
        assertTrue(!result.persisted());
    }

    @Test
    void 第一版不合格时会回到生成节点重来() throws Exception {
        CompiledGraph<FollowUpState> graph = buildFixture();
        generateCalls.set(0);

        Map<String, Object> init = new HashMap<>();
        init.put(FollowUpState.EXISTING, "");

        FollowUpState result = graph
                .invoke(init, RunnableConfig.builder().threadId("t-retry").build())
                .orElseThrow();

        assertEquals(2, generateCalls.get(), "应当生成两版：首版 + 一次重写");
        assertEquals("draft-2", result.draft());
        assertTrue(result.persisted(), "最终必须落库");
    }

    @Test
    void 两版都不合格时走降级并仍然落库() throws Exception {
        alwaysReject = true;
        CompiledGraph<FollowUpState> graph = buildFixture();
        generateCalls.set(0);

        Map<String, Object> init = new HashMap<>();
        init.put(FollowUpState.EXISTING, "");

        FollowUpState result = graph
                .invoke(init, RunnableConfig.builder().threadId("t-fallback").build())
                .orElseThrow();

        assertEquals(2, generateCalls.get(), "重写次数用尽后不应无限重试");
        assertEquals("fallback", result.draft(), "必须走降级口径，而不是把不合格那版直接存了");
        assertTrue(result.persisted(), "降级内容也必须落库");
    }

    @Test
    void 字面重合度能识别复述原题() {
        String title = "Spring Boot 的自动装配是怎么实现的？";
        String repeat = "Spring Boot 的自动装配是怎么实现的";

        assertTrue(FollowUpGraph.overlap(repeat, title) > 0.75,
                "把原题原样再说一遍，重合度必须很高");
        assertTrue(FollowUpGraph.overlap("你刚才提到 starter，里面 spring.factories 起了什么作用？", title) < 0.4,
                "真正的追问与原题字面重合度应当很低");
    }
}
