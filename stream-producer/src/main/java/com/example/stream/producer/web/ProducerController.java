package com.example.stream.producer.web;

import com.example.stream.common.Channels;
import com.example.stream.common.dto.OrderEvent;
import com.example.stream.producer.function.ProducerFunctions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * 生产者的验证接口 —— 通过 HTTP 触发各种发送场景。
 */
@RestController
public class ProducerController {

    /**
     * 注入各函数式生产者。
     *
     * <p>用 {@link ObjectProvider} 是为了容忍某个 Bean 不存在
     * （例如配置里没启用对应 binding 时）。</p>
     */
    // ★ 用 @Qualifier 按【函数 Bean 名】精确注入：
    //   应用里有多个 Supplier 类型的函数 Bean，按类型注入会产生歧义。
    //   这里的名字同时就是 binding 名，与 application.yml 中的配置一一对应。
    private final ObjectProvider<Supplier<Message<OrderEvent>>> orderSupplier;

    private final ObjectProvider<Supplier<Message<OrderEvent>>> partitionSupplier;

    private final ObjectProvider<Supplier<Message<OrderEvent>>> groupSupplier;


    private final StreamBridge streamBridge;

    public ProducerController(
            @org.springframework.beans.factory.annotation.Qualifier("order")
            ObjectProvider<Supplier<Message<OrderEvent>>> orderSupplier,
            @org.springframework.beans.factory.annotation.Qualifier("partition")
            ObjectProvider<Supplier<Message<OrderEvent>>> partitionSupplier,
            @org.springframework.beans.factory.annotation.Qualifier("group")
            ObjectProvider<Supplier<Message<OrderEvent>>> groupSupplier,
            StreamBridge streamBridge) {
        this.orderSupplier = orderSupplier;
        this.partitionSupplier = partitionSupplier;
        this.groupSupplier = groupSupplier;
        this.streamBridge = streamBridge;
    }

    /**
     * 发送一条订单消息（走函数式绑定的 orderSupplier）。
     */
    @PostMapping("/producer/order")
    public Map<String, Object> sendOrder(@RequestBody(required = false) OrderEvent order) {
        OrderEvent event = order != null ? order
                : new OrderEvent("ORD-HTTP-1", "user-http", "HTTP商品", 2, 199.0, "CREATED");

        Message<OrderEvent> message = orderSupplier.getIfAvailable(() -> () ->
                MessageBuilder.withPayload(event).setHeader("bizKey", event.getUserId()).build())
                .get();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("sent", true);
        result.put("orderId", event.getOrderId());
        result.put("headers", flatten(message.getHeaders()));
        return result;
    }

    /**
     * 发送 N 条订单消息。
     */
    @PostMapping("/producer/orders")
    public Map<String, Object> sendOrders(@RequestParam(value = "count", defaultValue = "3") int count) {
        Map<String, Object> result = new LinkedHashMap<>();
        int sent = 0;
        for (int i = 0; i < count; i++) {
            orderSupplier.getIfAvailable(() -> () ->
                    MessageBuilder.withPayload(new OrderEvent()).build()).get();
            sent++;
        }
        result.put("requested", count);
        result.put("sent", sent);
        return result;
    }

    /**
     * 发送一条带自定义头的消息。
     */
    @PostMapping("/producer/with-headers")
    public Map<String, Object> sendWithHeaders(@RequestParam(value = "traceId", defaultValue = "trace-http-001") String traceId,
                                               @RequestParam(value = "customFlag", defaultValue = "demo-flag") String customFlag) {
        OrderEvent event = new OrderEvent("ORD-HDR-1", "user-hdr", "带头消息", 1, 50.0, "CREATED");

        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader("bizKey", event.getUserId())
                .setHeader("traceId", traceId)
                .setHeader("customFlag", customFlag)
                .build();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("sent", true);
        result.put("headers", flatten(message.getHeaders()));
        return result;
    }

    /**
     * 发送带 contentType 的消息 —— 演示内容类型协商。
     *
     * <p>设置 {@code contentType} 头后，消费者端的解码器会按这个类型
     * 决定如何反序列化消息体（而不是用默认的 application/json）。</p>
     */
    @PostMapping("/producer/content-type")
    public Map<String, Object> sendWithContentType(
            @RequestParam(value = "contentType", defaultValue = MediaType.APPLICATION_JSON_VALUE) String contentType) {
        OrderEvent event = new OrderEvent("ORD-CT-1", "user-ct", "内容类型消息", 1, 66.0, "CREATED");

        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader("bizKey", event.getUserId())
                .setHeader("traceId", "trace-content-type")
                .setHeader(org.springframework.messaging.MessageHeaders.CONTENT_TYPE, contentType)
                .build();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("sent", true);
        result.put("contentType", contentType);
        result.put("headers", flatten(message.getHeaders()));
        return result;
    }

    /**
     * 用 StreamBridge 动态发送到指定 binding。
     */
    @PostMapping("/producer/bridge")
    public Map<String, Object> sendViaBridge(
            @RequestParam(value = "target", defaultValue = "errorOut") String target) {
        OrderEvent event = new OrderEvent("ORD-BRIDGE-1", "user-bridge", "桥接消息", 1, 77.0, "BRIDGE");

        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader("bizKey", event.getUserId())
                .setHeader("traceId", "trace-bridge")
                .build();

        boolean ok = streamBridge.send(target, message);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("sent", ok);
        result.put("targetBinding", target);
        result.put("headers", flatten(message.getHeaders()));
        return result;
    }

    /**
     * 发送一条带分区键的消息。
     */
    @PostMapping("/producer/partition")
    public Map<String, Object> sendPartitioned(@RequestParam(value = "count", defaultValue = "6") int count) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("sent", 0);
        for (int i = 0; i < count; i++) {
            partitionSupplier.getIfAvailable(() -> () ->
                    MessageBuilder.withPayload(new OrderEvent()).build()).get();
        }
        result.put("sent", count);
        result.put("partitionKeyHeader", "partitionKey");
        return result;
    }

    /**
     * 发送 N 条组消息 —— 验证消费者组的竞争消费语义。
     */
    @PostMapping("/producer/group")
    public Map<String, Object> sendGroup(@RequestParam(value = "count", defaultValue = "6") int count) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            groupSupplier.getIfAvailable(() -> () ->
                    MessageBuilder.withPayload(new OrderEvent()).build()).get();
        }
        result.put("sent", count);
        return result;
    }

    /**
     * 发送一条会触发消费者异常的消息（userId 含 fail）。
     */
    @PostMapping("/producer/failing")
    public Map<String, Object> sendFailing(@RequestParam(value = "orderId", defaultValue = "ORD-FAIL-1") String orderId) {
        OrderEvent event = new OrderEvent(orderId, "user-fail", "会失败的消息", 1, 1.0, "CREATED");
        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader("bizKey", event.getUserId())
                .setHeader("traceId", "trace-fail")
                .build();

        // 通过 StreamBridge 发到 errorOut（application.yml 中定义的 binding 名）
        boolean ok = streamBridge.send("errorOut", message);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("sent", ok);
        result.put("orderId", orderId);
        result.put("headers", flatten(message.getHeaders()));
        return result;
    }

    /**
     * 把 MessageHeaders 摊平成可序列化的 Map。
     */
    private Map<String, Object> flatten(org.springframework.messaging.MessageHeaders headers) {
        Map<String, Object> result = new LinkedHashMap<>();
        headers.forEach((k, v) -> {
            if (v instanceof byte[] bytes) {
                result.put(k, new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
            } else {
                result.put(k, String.valueOf(v));
            }
        });
        return result;
    }
}
