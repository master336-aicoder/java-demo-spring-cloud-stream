package com.example.stream.common;

/**
 * 通道名常量 —— 生产者与消费者之间的契约。
 *
 * <p><b>★ 为什么把通道名抽到 common 模块：</b></p>
 * <p>Spring Cloud Stream 里，"通道名"（binding 名）和"目的地"（destination）
 * 是两个概念：</p>
 * <ul>
 *   <li><b>binding 名</b>：应用内部标识一个输入/输出，配置用
 *       {@code spring.cloud.stream.bindings.<bindingName>.destination}；</li>
 *   <li><b>destination</b>：消息在 broker 上的实际位置（Kafka 的 topic /
 *       RabbitMQ 的 exchange+queue）。</li>
 * </ul>
 * <p>两侧应用约定同一个 binding 名与同一个 destination 就能互通。
 * 把它们放进 common 模块，可以让"契约"集中管理，避免两边写错。</p>
 */
public final class Channels {

    private Channels() {
    }

    // ===== Binding 名（应用内部标识）=====

    /**
     * 订单事件输出通道（生产者侧）。
     */
    public static final String ORDER_OUT = "order-out";

    /**
     * 订单事件输入通道（消费者侧）。
     */
    public static final String ORDER_IN = "order-in";

    /**
     * 审计日志通道。
     */
    public static final String AUDIT_OUT = "audit-out";

    public static final String AUDIT_IN = "audit-in";

    /**
     * 错误演示通道。
     */
    public static final String ERROR_OUT = "error-out";

    public static final String ERROR_IN = "error-in";

    /**
     * 分区演示通道。
     */
    public static final String PARTITION_OUT = "partition-out";

    public static final String PARTITION_IN = "partition-in";

    /**
     * 消费者组演示通道（两个消费者竞争消费同一分区）。
     */
    public static final String GROUP_IN = "group-in";

    // ===== Destination（broker 上的实际位置）=====

    /**
     * 订单主题。
     */
    public static final String TOPIC_ORDER = "demo.order";

    /**
     * 审计主题。
     */
    public static final String TOPIC_AUDIT = "demo.audit";

    /**
     * 错误演示主题。
     */
    public static final String TOPIC_ERROR = "demo.error";

    /**
     * 分区演示主题（3 个分区）。
     */
    public static final String TOPIC_PARTITION = "demo.partition";

    /**
     * 消费者组演示主题。
     */
    public static final String TOPIC_GROUP = "demo.group";
}
