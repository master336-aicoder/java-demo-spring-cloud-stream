package com.example.stream.producer.function;

import com.example.stream.common.dto.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * StreamBridge 演示 —— Stream 4.x 的动态发送能力。
 *
 * <p><b>★ 为什么需要 StreamBridge：</b></p>
 * <p>函数式模型下，一个 {@code Supplier} Bean 只能向<b>一个固定的</b> binding 发送消息。
 * 但很多场景需要"运行时决定发到哪个通道"，例如：</p>
 * <ul>
 *   <li>按业务类型路由到不同 topic；</li>
 *   <li>把"死信"消息转发到专门的 topic；</li>
 *   <li>在一个应用里同时作为多个通道的生产者。</li>
 * </ul>
 * <p>{@code StreamBridge} 提供了<b>动态发送</b>的能力：
 * 发送时指定目标 binding 名，而不是在 Bean 定义时固定。</p>
 *
 * <p><b>用法要点：</b></p>
 * <pre>
 * streamBridge.send("目标binding名", message);
 * </pre>
 * <p>目标 binding 名必须在 {@code spring.cloud.stream.bindings} 或
 * {@code spring.cloud.stream.dynamic} 中有对应配置，
 * 否则 Stream 会用动态 binding 规则自动创建（默认名为
 * {@code <destination>-<random>}）。</p>
 */
@Configuration
public class StreamBridgeConfig {

    private static final Logger log = LoggerFactory.getLogger(StreamBridgeConfig.class);

    /**
     * 使用 StreamBridge 动态发送的函数。
     *
     * <p>它是一个 {@code Function<Message<?>, Boolean>}：
     * 收到消息后用 {@code StreamBridge} 发往指定 binding，
     * 返回 {@code true} 表示发送成功（Stream 会据此提交 offset）。</p>
     */
    @Bean
    public Function<Message<?>, Boolean> bridge(StreamBridge streamBridge) {
        AtomicLong seq = new AtomicLong(0);

        return message -> {
            OrderEvent event = (OrderEvent) message.getPayload();
            String targetBinding = message.getHeaders().get("targetBinding", String.class);
            if (targetBinding == null) {
                targetBinding = "errorOut";
            }

            Message<OrderEvent> out = MessageBuilder.withPayload(event)
                    .setHeader("sentBy", "StreamBridge")
                    .setHeader("originalHeaders", message.getHeaders())
                    .build();

            long id = seq.incrementAndGet();
            boolean ok = streamBridge.send(targetBinding, out);

            log.info("[StreamBridge] #{} 发送到 binding '{}' 结果={}, orderId={}, 原始 headers={}",
                    id, targetBinding, ok, event.getOrderId(), message.getHeaders());

            return ok;
        };
    }
}
