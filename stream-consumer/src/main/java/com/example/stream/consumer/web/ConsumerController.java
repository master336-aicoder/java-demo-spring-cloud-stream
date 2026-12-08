package com.example.stream.consumer.web;

import com.example.stream.consumer.function.ConsumerFunctions;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 消费者侧的观察接口 —— 查看消息是否被消费、消费计数与消息头。
 */
@RestController
public class ConsumerController {

    private final ConsumerFunctions consumerFunctions;

    public ConsumerController(ConsumerFunctions consumerFunctions) {
        this.consumerFunctions = consumerFunctions;
    }

    /**
     * 各消费者的消费计数。
     */
    @GetMapping("/consumer/stats")
    public Map<String, Integer> stats() {
        return consumerFunctions.stats();
    }

    /**
     * 最后收到的消息详情（含消息头）。
     */
    @GetMapping("/consumer/last")
    public Map<String, Object> last() {
        Map<String, Object> result = new LinkedHashMap<>(consumerFunctions.lastReceived());
        return result;
    }
}
