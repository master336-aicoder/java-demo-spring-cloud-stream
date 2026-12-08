package com.example.stream.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 消费者应用入口。
 *
 * <p>本应用同时演示 Stream 的几种典型消费形态：</p>
 * <ul>
 *   <li>普通 {@code Consumer<T>} —— 一条消息一个消费者；</li>
 *   <li>{@code Consumer<Message<T>>} —— 需要读取消息头时使用；</li>
 *   <li>多个 Consumer 绑定<b>同一个 destination</b> —— 竞争消费（消费者组）；</li>
 *   <li>多个 Consumer 绑定<b>不同 destination</b> —— 广播，每个都收到全量。</li>
 *   <li>带 {@code retry} / {@code fallback} 配置的绑定 —— 错误处理。</li>
 * </ul>
 */
@SpringBootApplication
public class StreamConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(StreamConsumerApplication.class, args);
    }
}
