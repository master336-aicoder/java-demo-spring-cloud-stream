package com.example.stream.consumer.function;

import com.example.stream.common.dto.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.Message;
import org.springframework.retry.backoff.FixedBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * 消费者侧的函数式绑定。
 */
@Configuration
public class ConsumerFunctions {

    private static final Logger log = LoggerFactory.getLogger(ConsumerFunctions.class);

    /**
     * 收到的消息记录（供 HTTP 接口查询）。
     */
    private final Map<String, AtomicInteger> receivedCounters = new LinkedHashMap<>();

    private final Map<String, Object> lastReceived = new LinkedHashMap<>();

    /**
     * 普通订单消费者 —— 最常见的形态。
     *
     * <p>函数式模型下，Consumer Bean 的<b>方法名</b>就是 binding 名。</p>
     */
    @Bean
    public Consumer<OrderEvent> order() {
        return event -> {
            log.info("[消费者-订单] 收到订单 orderId={}, userId={}, product={}, amount={}",
                    event.getOrderId(), event.getUserId(), event.getProduct(), event.getAmount());
            record("order", event);
        };
    }

    /**
     * 带消息头的消费者 —— 演示 headers 的传递。
     *
     * <p>使用 {@code Consumer<Message<T>>} 形态可以拿到完整的
     * {@link org.springframework.messaging.MessageHeaders}。</p>
     */
    @Bean
    public Consumer<Message<OrderEvent>> audit() {
        return message -> {
            OrderEvent event = message.getPayload();
            Object traceId = message.getHeaders().get("traceId");
            Object bizKey = message.getHeaders().get("bizKey");
            Object contentType = message.getHeaders().get(org.springframework.messaging.MessageHeaders.CONTENT_TYPE);

            log.info("[消费者-审计] orderId={}, traceId={}, bizKey={}, contentType={}, 全部头={}",
                    event.getOrderId(), traceId, bizKey, contentType, message.getHeaders());

            Map<String, Object> info = new LinkedHashMap<>();
            info.put("orderId", event.getOrderId());
            info.put("traceId", String.valueOf(traceId));
            info.put("bizKey", String.valueOf(bizKey));
            info.put("contentType", String.valueOf(contentType));
            info.put("allHeaders", message.getHeaders());
            lastReceived.put("audit", info);

            record("audit", event);
        };
    }

    /**
     * 分区消费者 —— 演示分区语义。
     *
     * <p><b>★ RabbitMQ 与 Kafka 的一个重要差异：</b></p>
     * <p>Kafka binder 会把分区号放进 {@code KafkaHeaders.RECEIVED_PARTITION_ID}
     * 消息头，消费者可以直接读到。</p>
     * <p>而 <b>RabbitMQ binder 没有对应的分区号消息头</b> ——
     * 它用"每个分区一个队列 + 用分区下标做 routing key"的方式实现分区
     * （实测 routing key 为 {@code demo.partition.key-0}）。
     * 所以这里 {@code partitionId} 会是 {@code null}，
     * 分区信息体现在【队列名】和【routing key】上。</p>
     */
    @Bean
    public Consumer<Message<OrderEvent>> partition() {
        return message -> {
            OrderEvent event = message.getPayload();
            Object partitionId = message.getHeaders().get("partitionId");
            Object partitionKey = message.getHeaders().get("partitionKey");
            Object nativeKey = message.getHeaders().get("partitionKeyExpressionValue");

            log.info("[消费者-分区] orderId={}, 分区号={}, 分区键={}, 原生键值={}",
                    event.getOrderId(), partitionId, partitionKey, nativeKey);

            Map<String, Object> info = new LinkedHashMap<>();
            info.put("orderId", event.getOrderId());
            info.put("partitionId", String.valueOf(partitionId));
            info.put("partitionKey", String.valueOf(partitionKey));
            lastReceived.put("partition", info);

            record("partition", event);
        };
    }

    /**
     * 消费者组 A —— 与 {@code groupConsumerB} 竞争消费同一个 destination。
     *
     * <p><b>★ 竞争消费（消费者组）的语义：</b>
     * 同组内的多个消费者实例<b>共享</b>该分区的消费进度，
     * 一条消息只会被<b>其中一个</b>实例消费到（负载均衡）。</p>
     */
    @Bean
    public Consumer<OrderEvent> groupA() {
        return event -> {
            log.info("[消费者组-A] 抢到 orderId={}", event.getOrderId());
            record("group-A", event);
        };
    }

    /**
     * 消费者组 B —— 与 {@code groupConsumerA} 竞争消费。
     */
    @Bean
    public Consumer<OrderEvent> groupB() {
        return event -> {
            log.info("[消费者组-B] 抢到 orderId={}", event.getOrderId());
            record("group-B", event);
        };
    }

    /**
     * 错误演示消费者 —— 验证<b>重试</b>与<b>降级</b>。
     *
     * <p><b>★★ 本方法是本工程最重要的机制说明之一，实测踩坑后得出：</b></p>
     *
     * <p><b>【binder 层重试】与【函数内降级】是互斥的。</b></p>
     * <ul>
     *   <li>binder 层的重试（{@code max-attempts}）要求异常<b>从函数里逃逸</b>，
     *       逃逸后 binder 捕获并重新投递 —— 实测能看到 3 次调用、间隔 1 秒；</li>
     *   <li>而一旦函数内部 {@code try-catch} 把异常吃掉，
     *       binder <b>根本感知不到失败</b>，重试也就不会发生。</li>
     * </ul>
     *
     * <p>★ 所以要同时演示"重试 + 降级"，必须在<b>函数内部</b>自己实现重试
     * （本方法用 Spring Retry 的 {@code RetryTemplate}），
     * 重试耗尽后再 catch 并降级 —— 这也是 4.x 的推荐做法。</p>
     *
     * <p><b>另一条更地道的生产实践：</b>让异常逃逸出函数，binder 重试耗尽后
     * 消息进入 DLQ（{@code autoBindDlq=true}），
     * 再由专门的 DLQ 消费者做补偿或人工干预。</p>
     *
     * <p><b>★ 另一个版本事实（实测 + 源码双重确认）：</b>
     * Spring Cloud Stream 4.1.6 与 Spring Cloud Function 4.1.6
     * <b>都没有</b> {@code fallbackConsumer} 这个配置项了 —— 它是 Stream 2.x 的遗产。
     * 证据：{@code spring-cloud-stream-4.1.6-sources.jar} 中全局搜索 {@code fallback}，
     * 整个 {@code org.springframework.cloud.stream} 包只有一处无关命中。</p>
     */
    @Bean
    public Consumer<OrderEvent> error() {
        // 函数内重试：3 次，间隔 1 秒
        RetryTemplate retryTemplate = new RetryTemplate();
        SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy(3);
        FixedBackOffPolicy backOff = new FixedBackOffPolicy();
        backOff.setBackOffPeriod(1000L);   // 固定间隔 1 秒
        retryTemplate.setRetryPolicy(retryPolicy);
        retryTemplate.setBackOffPolicy(backOff);

        return event -> {
            if (event.getUserId() != null && event.getUserId().contains("fail")) {
                log.warn("[消费者-错误] 检测到失败订单 orderId={}，开始函数内重试（最多 3 次）", event.getOrderId());
                try {
                    // ★ 内部重试；全部失败后走 recoverer（即降级）
                    retryTemplate.execute(context -> {
                        context.setAttribute("orderId", event.getOrderId());
                        log.error("[消费者-错误] 第 {} 次尝试处理 orderId={} —— 主动抛出异常",
                                context.getRetryCount() + 1, event.getOrderId());
                        throw new IllegalStateException("模拟处理失败: " + event.getOrderId());
                    }, context -> {
                        // ★ recoverer = 降级兜底
                        log.error("[降级] 重试 {} 次后仍然失败，已降级。orderId={}",
                                context.getRetryCount(), event.getOrderId());
                        record("fallback", event);
                        return null;
                    });
                } catch (Exception e) {
                    log.error("[降级] 降级处理本身异常 orderId={}, 异常={}", event.getOrderId(), e.getMessage());
                    record("fallback", event);
                }
                return;
            }
            log.info("[消费者-错误] 正常处理 orderId={}", event.getOrderId());
            record("error", event);
        };
    }

    /**
     * 记录消费计数。
     */
    private void record(String name, OrderEvent event) {
        receivedCounters.computeIfAbsent(name, k -> new AtomicInteger(0)).incrementAndGet();
        lastReceived.put(name, event);
    }

    /**
     * 暴露消费统计。
     */
    public Map<String, Integer> stats() {
        Map<String, Integer> result = new LinkedHashMap<>();
        receivedCounters.forEach((k, v) -> result.put(k, v.get()));
        return result;
    }

    /**
     * 暴露最后一条消息详情。
     */
    public Map<String, Object> lastReceived() {
        return new LinkedHashMap<>(lastReceived);
    }
}
