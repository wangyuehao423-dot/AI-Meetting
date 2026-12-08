package com.example.interview.ai;

import org.springframework.stereotype.Service;

/**
 * 追问决策服务：把评分映射成追问策略。
 *
 * <p>职责单一：只做「分数 → 策略」的映射，不执行任何节点。
 * 真正的执行在 {@link FollowUpGraph}，这里只负责给那张图一个起点。
 *
 * <p>为什么策略用枚举而不是链名字符串：原来返回的是 LiteFlow 的链名
 * （{@code followUpDeepChain}），那个字符串的唯一用途是去规则文件里查一条链——
 * 框架换了，字符串就该跟着消失。用枚举之后，如果哪天多一档策略，编译器会把
 * 所有 {@code switch} 都点出来，漏改不可能发生。
 */
@Service
public class FollowUpDecisionService {

    /** 追问深度。分数段决定档位，档位决定提示词口径，仅此三档。 */
    public enum Strategy {
        /** 基础：概念不清，从定义和最小例子问起。 */
        BASIC,
        /** 常规：基本正确但不够深，补实现细节与排障过程。 */
        NORMAL,
        /** 深度：答得好，挖边界条件、性能取舍与架构决策。 */
        DEEP
    }

    /**
     * 按分数给出追问计划。
     *
     * @param score 本题评分（0-100）
     * @return 策略、等级标签、追问目标
     */
    public FollowUpPlan decide(int score) {
        if (score < 60) {
            return new FollowUpPlan(
                    Strategy.BASIC,
                    "基础追问",
                    "补齐概念定义、核心原理和最小可运行例子");
        }
        if (score >= 80) {
            return new FollowUpPlan(
                    Strategy.DEEP,
                    "深度追问",
                    "验证边界条件、性能取舍、故障恢复与架构决策");
        }
        return new FollowUpPlan(
                Strategy.NORMAL,
                "常规追问",
                "补充实现细节、排障过程和验证方式");
    }

    /**
     * 只要策略名时的轻量入口（评分回放分支用：库里只存了分数，没存策略）。
     *
     * @return {@code BASIC} / {@code NORMAL} / {@code DEEP}
     */
    public String chooseStrategy(int score) {
        return decide(score).strategy().name();
    }

    /**
     * 追问计划。
     *
     * @param strategy  追问深度档位，决定提示词口径
     * @param level     中文等级标签（基础追问/常规追问/深度追问），落库并给前端区分展示
     * @param objective 本次追问要补什么，拼进提示词防止跑偏
     */
    public record FollowUpPlan(
            Strategy strategy,
            String level,
            String objective
    ) {
    }
}
