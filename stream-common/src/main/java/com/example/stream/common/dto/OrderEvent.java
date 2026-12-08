package com.example.stream.common.dto;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * 订单事件 —— 生产者发出、消费者接收的消息体。
 *
 * <p><b>消息体与事件头的分工：</b></p>
 * <ul>
 *   <li><b>payload</b>（本类）：业务数据，序列化成消息体；</li>
 *   <li><b>headers</b>：元数据（分区键、追踪 ID、内容类型等），
 *       由 binder 负责在生产者与消费者之间传递。</li>
 * </ul>
 *
 * <p><b>★ 消息体应保持"自包含"：</b>消费者不应该依赖消息头里的业务数据，
 * 消息头只放路由和元信息。否则换 binder、换分区策略时容易出问题。</p>
 */
public class OrderEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String orderId;

    private String userId;

    private String product;

    private Integer quantity;

    private Double amount;

    /**
     * 事件类型 —— 演示同一个 topic 上承载多种事件。
     */
    private String eventType;

    private LocalDateTime createTime;

    public OrderEvent() {
    }

    public OrderEvent(String orderId, String userId, String product,
                      Integer quantity, Double amount, String eventType) {
        this.orderId = orderId;
        this.userId = userId;
        this.product = product;
        this.quantity = quantity;
        this.amount = amount;
        this.eventType = eventType;
        this.createTime = LocalDateTime.now();
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getProduct() {
        return product;
    }

    public void setProduct(String product) {
        this.product = product;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public void setQuantity(Integer quantity) {
        this.quantity = quantity;
    }

    public Double getAmount() {
        return amount;
    }

    public void setAmount(Double amount) {
        this.amount = amount;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public LocalDateTime getCreateTime() {
        return createTime;
    }

    public void setCreateTime(LocalDateTime createTime) {
        this.createTime = createTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof OrderEvent that)) {
            return false;
        }
        return Objects.equals(orderId, that.orderId)
                && Objects.equals(userId, that.userId)
                && Objects.equals(product, that.product)
                && Objects.equals(quantity, that.quantity)
                && Objects.equals(amount, that.amount)
                && Objects.equals(eventType, that.eventType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, userId, product, quantity, amount, eventType);
    }

    @Override
    public String toString() {
        return "OrderEvent{orderId='" + orderId + "', userId='" + userId + "', product='"
                + product + "', quantity=" + quantity + ", amount=" + amount
                + ", eventType='" + eventType + "', createTime=" + createTime + "}";
    }
}
