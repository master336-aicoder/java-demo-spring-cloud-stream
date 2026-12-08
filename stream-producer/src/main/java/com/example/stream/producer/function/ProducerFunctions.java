package com.example.stream.producer.function;

import com.example.stream.common.Channels;
import com.example.stream.common.dto.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * 生产者侧的函数式绑定。
 *
 * <p><b>★ 函数式模型的核心：</b>你只需要声明一个
 * {@code Supplier<T>}（或 {@code Function<Message<?>, T>}）Bean，
 * Stream 会自动把它绑定到一个输出通道上，方法名即 binding 名。</p>
 *
 * <p>绑定名的解析顺序：</p>
 * <ol>
 *   <li>如果方法名在 {@code spring.cloud.stream.function.bindings} 中有配置，用配置里的名字；</li>
 *   <li>否则用方法名本身（本例中 {@code orderSupplier}）；</li>
 *   <li>配置项 {@code spring.cloud.stream.function.bindings.orderSupplier.destination}
 *       决定它发到哪个 destination。</li>
 * </ol>
 */
@Configuration
public class ProducerFunctions {

    private static final Logger log = LoggerFactory.getLogger(ProducerFunctions.class);

    private final AtomicLong counter = new AtomicLong(0);

    /**
     * 订单事件生产者。
     *
     * <p>返回 {@code Message<OrderEvent>} 而非裸对象，是为了能设置
     * <b>消息头（headers）</b> —— 消息头是 binder 传递元数据的方式，
     * 包含分区键、内容类型、追踪 ID 等。</p>
     *
     * <p>这里设置了三个自定义头，用于演示消息头的传递：</p>
     * <ul>
     *   <li>{@code bizKey} —— 业务主键，可用于分区键；</li>
     *   <li>{@code traceId} —— 链路追踪 ID；</li>
     *   <li>{@code customFlag} —— 任意自定义标志。</li>
     * </ul>
     */
    @Bean
    public Supplier<Message<OrderEvent>> order() {
        return () -> {
            long seq = counter.incrementAndGet();
            OrderEvent event = new OrderEvent(
                    "ORD-" + seq,
                    "user-" + (seq % 3 + 1),
                    "商品-" + seq,
                    (int) (seq % 5 + 1),
                    99.5 * (seq % 5 + 1),
                    "CREATED");

            log.info("[生产者] 生成消息 seq={}, orderId={}, bizKey={}", seq, event.getOrderId(), event.getUserId());

            return MessageBuilder.withPayload(event)
                    .setHeader("bizKey", event.getUserId())
                    .setHeader("traceId", "trace-" + seq)
                    .setHeader("customFlag", "demo")
                    .build();
        };
    }

    /**
     * 审计日志生产者 —— 纯 {@link Supplier} 形态。
     *
     * <p><b>★ 一个实测踩过的坑：</b>我最初把这个函数写成
     * {@code Function<Message<?>, Message<OrderEvent>>} 形态
     * （想顺便演示"读取原始消息头"），结果<b>它被 Stream 判定成了消费者</b>——
     * 因为形参是 {@code Message}，Stream 认为它需要一个输入 binding，
     * 于是生成了一个 {@code audit-in-0} 输入通道，函数体永远等不到输入、不执行。</p>
     *
     * <p>★ 判定规则：</p>
     * <ul>
     *   <li>{@code Supplier<T>} → 纯生产者；</li>
     *   <li>{@code Consumer<T>} → 纯消费者；</li>
     *   <li>{@code Function<Message<?>, ?>} → <b>输入</b>是消息 → 被判为消费者；</li>
     *   <li>{@code Function<?, Message<?>>} → <b>输出</b>是消息 → 被判为生产者。</li>
     * </ul>
     * <p>因此"读取原始消息头"的演示放在<b>消费者</b>侧更合适
     * （见 {@code ConsumerFunctions#audit}）。</p>
     */
    @Bean
    public Supplier<Message<OrderEvent>> audit() {
        return () -> {
            OrderEvent event = new OrderEvent(
                    "AUDIT-" + counter.incrementAndGet(),
                    "audit-user",
                    "审计事件",
                    1,
                    0.0,
                    "AUDIT");

            log.info("[生产者-审计] 生成审计事件 orderId={}", event.getOrderId());

            return MessageBuilder.withPayload(event)
                    .setHeader("bizKey", event.getUserId())
                    .setHeader("traceId", "trace-audit-" + event.getOrderId())
                    .setHeader("customFlag", "audit")
                    .build();
        };
    }

    /**
     * 消费者组演示生产者 —— 发送到 demo.group。
     *
     * <p>这条消息会由消费者组里的 A、B 两个实例<b>竞争</b>消费，
     * 也就是说：一条消息只会被其中一个实例收到。</p>
     */
    @Bean
    public Supplier<Message<OrderEvent>> group() {
        AtomicLong seq = new AtomicLong(0);
        return () -> {
            long n = seq.incrementAndGet();
            OrderEvent event = new OrderEvent(
                    "G-ORD-" + n,
                    "group-user-" + (n % 2 + 1),
                    "组商品-" + n,
                    1,
                    20.0 * n,
                    "GROUP");
            log.info("[生产者-组] seq={}, orderId={}", n, event.getOrderId());
            return MessageBuilder.withPayload(event)
                    .setHeader("bizKey", event.getUserId())
                    .build();
        };
    }

    /**
     * 分区演示生产者 —— 演示分区键的设置。
     *
     * <p><b>★ 分区键有三种设置方式，优先级从高到低：</b></p>
     * <ol>
     *   <li><b>消息头</b> {@code partitionKey}（本例）——
     *       最灵活，可按条消息决定；</li>
     *   <li><b>producer 级别的分区键表达式</b>
     *       {@code spring.cloud.stream.bindings.xxx.producer.partition-key-expression}；</li>
     *   <li><b>默认分区策略</b>（round-robin / by 消息 key）。</li>
     * </ol>
     */
    @Bean
    public Supplier<Message<OrderEvent>> partition() {
        AtomicLong seq = new AtomicLong(0);
        return () -> {
            long n = seq.incrementAndGet();
            // 用 userId 作为分区键：同一用户的消息总是进同一分区
            String partitionKey = "user-" + (n % 3 + 1);

            OrderEvent event = new OrderEvent(
                    "P-ORD-" + n,
                    partitionKey,
                    "分区商品-" + n,
                    1,
                    10.0 * n,
                    "PARTITIONED");

            log.info("[生产者-分区] seq={}, 分区键={}", n, partitionKey);

            return MessageBuilder.withPayload(event)
                    .setHeader("partitionKey", partitionKey)
                    .build();
        };
    }
}
