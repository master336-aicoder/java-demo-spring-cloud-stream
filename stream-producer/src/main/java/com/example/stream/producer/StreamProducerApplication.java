package com.example.stream.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 生产者应用入口。
 *
 * <p><b>★ Stream 的两种编程模型：</b></p>
 * <table border="1">
 *   <caption>注解式 vs 函数式</caption>
 *   <tr><th></th><th>注解式（已废弃）</th><th>函数式（推荐）</th></tr>
 *   <tr><td>生产者</td>
 *       <td>{@code @EnableBinding(MyChannel.class)}<br>接口里定义
 *           {@code @Output MessageChannel channel()}</td>
 *       <td>直接声明一个 {@code Supplier<T>} Bean</td></tr>
 *   <tr><td>消费者</td>
 *       <td>{@code @StreamListener} 方法</td>
 *       <td>直接声明一个 {@code Consumer<T>} / {@code Function<T, R>} Bean</td></tr>
 *   <tr><td>现状</td>
 *       <td>Spring Cloud Stream 4.x 已移除
 *           {@code @EnableBinding} 与 {@code @StreamListener}</td>
 *       <td>唯一推荐方式</td></tr>
 * </table>
 *
 * <p>本工程全部采用<b>函数式模型</b>。</p>
 */
@SpringBootApplication
public class StreamProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(StreamProducerApplication.class, args);
    }
}
