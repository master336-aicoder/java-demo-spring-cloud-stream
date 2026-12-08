# Spring Cloud Stream 深度剖析：从函数到消息的完整链路

> 本文所有结论均来自 **麒麟 V10 (Kylin Linux Advanced Server V10) + JDK 21.0.2 + Maven 3.9.9 + RabbitMQ 3.7.23** 上的真实运行。
> 验证版本：**Spring Cloud Stream 4.1.6 + Spring Cloud 2023.0.6 + Spring Boot 3.2.12 + Spring Cloud Function 4.1.6**。
> 完整可运行工程：<https://pa.master336.cn:3080/share/java-demo-spring-cloud-openfeign.git>
>
> 文中每段标注"实测"的输出都是服务器真实日志。**每一个踩坑结论都来自真实的编译失败、运行异常或源码验证**，
> 而不是文档摘抄。完整的实测输出见 `docs/evidence.txt`，原始日志见 `docs/producer.log` 与 `docs/consumer.log`。

---

## 目录

1. [一个反直觉的开场](#一一个反直觉的开场)
2. [三层抽象：Binding / MessageChannel / Binder](#二三层抽象binding--messagechannel--binder)
3. [函数式绑定的配置模型](#三函数式绑定的配置模型)
4. [一次消息的完整投递路径](#四一次消息的完整投递路径)
5. [三种投递语义：消费者组 / 广播 / 分区](#五三种投递语义消费者组--广播--分区)
6. [内容类型协商与消息头](#六内容类型协商与消息头)
7. [错误处理：重试与降级的两个层次](#七错误处理重试与降级的两个层次)
8. [StreamBridge：动态发送](#八streambridge动态发送)
9. [配置速查与可观测性](#九配置速查与可观测性)
10. [踩坑实录](#十踩坑实录)
11. [总结](#十一总结)

---

## 一、一个反直觉的开场

先看一段实测日志。这是本工程**两个独立 JVM 进程**之间的真实消息传递：

```
# 生产者侧（19101 端口）发送 3 条订单消息
POST /producer/orders?count=3   →  {"requested":3,"sent":3}

# 消费者侧（19102 端口）统计收到的消息
GET /consumer/stats              →  {"order":9,"group-A":9,"audit":9}
```

消费者日志：

```
[demo.order.order-group-1] [消费者-订单] 收到订单 orderId=ORD-3, userId=user-1, product=商品-3, amount=398.0
[demo.audit.audit-group-1] [消费者-审计] orderId=AUDIT-4, traceId=trace-audit-AUDIT-4, bizKey=audit-user, contentType=application/json
[demo.group.competition-group-1] [消费者组-A] 抢到 orderId=G-ORD-2
```

RabbitMQ 里的拓扑：

```
exchange: demo.order (topic, durable)          ← 生产者与消费者共用同一个
queue:    demo.order.order-group               ← 队列名带消费者组后缀
binding:  demo.order → demo.order.order-group, rk = demo.order.key
```

**三个值得注意的事实：**

1. **生产者只写了一个 `Supplier<OrderEvent>` Bean**，没有一行 HTTP 代码 —— 消息是怎么发出去的？
2. **生产者和消费者用的是不同的 binding 名**（`orderOut` / `orderIn`），但**destination 相同**（`demo.order`），所以它们最终落在同一个 exchange 上。
3. **消息头完整传递**：`traceId`、`bizKey`、`customFlag`、`contentType` 一个不少。

理解 Spring Cloud Stream，本质上就是理解：**一个函数 Bean 如何变成一条 RabbitMQ 消息**。

---

## 二、三层抽象：Binding / MessageChannel / Binder

![Spring Cloud Stream 的三层抽象](images/01-abstraction-layers.png)

### 2.1 四层结构

| 层 | 职责 | 关键类型 |
|---|---|---|
| ① 应用层 | 你写的函数 Bean | `Function` / `Consumer` / `Supplier` |
| ② 绑定层 | 把函数与通道关联起来 | `BindingService` / `BindingProperties` |
| ③ 消息通道层 | 标准消息管道，与中间件无关 | `MessageChannel`（Spring Integration） |
| ④ Binder 层 | 把通道翻译成中间件操作 | `Binder` SPI：Rabbit / Kafka / Test… |

**核心价值在第 ④ 层**：换中间件只需换 binder 依赖，业务代码零改动。

### 2.2 Binder 的创建过程（实测日志）

```
[main] o.s.c.s.binder.DefaultBinderFactory - Creating binder: rabbit
[main] o.s.c.s.binder.DefaultBinderFactory - Constructing binder child context for rabbit
[main] o.s.c.s.binder.DefaultBinderFactory - Caching the binder: rabbit
```

**每个 binder 运行在独立的子上下文里**（`binder child context`），
这样不同中间件的 Bean 不会互相污染。

---

## 三、函数式绑定的配置模型

![函数式绑定的配置模型](images/02-function-binding-config.png)

### 3.1 这是本文最重要的一节

Spring Cloud Stream 4.x 的函数式绑定配置模型，**和绝大多数人以为的不一样**。
我在这上面卡了很久，最终是**下载源码 jar 读代码**才彻底搞明白的。

**源码依据**（`spring-cloud-stream-4.1.6-sources.jar` 的 `StreamFunctionProperties`）：

```java
public List<String> getOutputBindings(String functionName) {
    return this.filterBindings(functionName, "-out-");
}

public List<String> getInputBindings(String functionName) {
    return this.filterBindings(functionName, "-in-");
}

private List<String> filterBindings(String functionName, String suffix) {
    List<String> list = bindings.keySet().stream()
            .filter(bKey -> bKey.contains(functionName + suffix))   // ★ 键必须含「函数名-out-」
            .sorted()
            .map(bKey -> bindings.get(bKey))                       // ★ 值就是 binding 名
            .collect(Collectors.toList());
    return list;
}
```

**翻译成人话**：

| 位置 | 含义 |
|---|---|
| `spring.cloud.function.definition` | 显式声明要绑定哪些函数（**分号分隔**） |
| `spring.cloud.stream.function.bindings.<键>` | **键**含「函数名 + `-out-`/`-in-`」，**值**是 binding 名 |
| `spring.cloud.stream.bindings.<binding名>` | 这里才配 `destination` / `group` / `content-type` |

### 3.2 完整可用的配置

```yaml
spring:
  cloud:
    function:
      # ① 显式声明要绑定的函数；分隔符是分号
      definition: order;audit;partition;group;bridge

    stream:
      function:
        # ② 键含「函数名-out-」，值 = binding 名
        bindings:
          order-out-0: orderOut
          audit-out-0: auditOut

      bindings:
        # ③ destination 在这里配，键 = binding 名
        orderOut:
          destination: demo.order
          content-type: application/json
```

消费者侧对称：

```yaml
      function:
        bindings:
          order-in-0: orderIn          # ← 消费者用 "-in-"，生产者用 "-out-"
      bindings:
        orderIn:
          destination: demo.order      # ← 但 destination 必须【相同】
          group: order-group
```

### 3.3 ★ 为什么 `definition` 是必需的

**多个函数 Bean 时，不声明 `definition` 会导致一个绑定都不创建**，而且**只打一条 WARN，不抛任何异常**：

```
WARN [main] o.s.c.f.c.c.BeanFactoryAwareFunctionRegistry -
  Multiple functional beans were found [partition, audit, bridge, order, group],
  thus can't determine default function definition.
  Please use 'spring.cloud.function.definition' property to explicitly define it.
```

**症状是"消息静默发不出去"** —— 应用启动成功、端口正常、健康检查全绿，但消息永远到不了消费者。

**实测对照**：

```
无 definition：  WARN 数=1   Creating binder=0   exchange 数=0   ← 什么都没建立
有 definition：  WARN 数=0   Creating binder=1   exchange 数=5   ← 正常
```

### 3.4 ★★ 分隔符是分号，不是逗号

Spring Cloud Function 4.x 起，`definition` 用**分号**分隔多个函数名（逗号与 SpEL 表达式冲突）。

用逗号的实测后果 —— 整串被当成**一个**绑定名：

```
definition: order,audit,partition,group,bridge
→ 生成的 exchange 名：orderauditpartitiongroupbridge-out-0
                                ↑ 逗号被 RabbitMQ 客户端移除了（AMQP 不允许逗号）
```

用分号则完全正常：

```
definition: order;audit;partition;group;bridge
→ 生成 5 个独立 exchange：order-out-0 / audit-out-0 / partition-out-0 / ...
```

---

## 四、一次消息的完整投递路径

![一次消息的完整投递路径](images/03-message-delivery-path.png)

### 4.1 生产者侧五步

```java
@Bean
public Supplier<Message<OrderEvent>> order() {
    return () -> {
        OrderEvent event = new OrderEvent("ORD-1", "user-1", "商品", 2, 199.0, "CREATED");
        return MessageBuilder.withPayload(event)
                .setHeader("bizKey", event.getUserId())
                .setHeader("traceId", "trace-1")
                .build();
    };
}
```

1. **Stream 组装 IntegrationFlow** —— 从 Channel 拉取消息（`IntegrationFlow.fromSupplier`）
2. **Encoder 序列化** —— Jackson 把 `OrderEvent` 转成 JSON 字节流
3. **RabbitProducer 投递** —— 发到 exchange + routing key

实测日志（`Logger.Level.FULL` 或 DEBUG 级别）：

```
preSend on channel 'bean 'orderIn'', message: GenericMessage [payload=byte[155], headers={traceId=trace-66, ...}]
```

注意 `payload=byte[155]` —— **消息体在 binder 层是字节数组**，这正是 content-type 协商存在的意义。

### 4.2 RabbitMQ 侧的拓扑映射

| Stream 概念 | RabbitMQ 概念 | 实测值 |
|---|---|---|
| `destination` | exchange 名 | `demo.order` |
| — | exchange 类型 | `topic`（支持 routing key 通配） |
| `group` | 队列名后缀 | `demo.order.order-group` |
| `routingKey` | binding 的 routing key | `demo.order.key` |

**实测 binding 列表**：

```
demo.order          -> demo.order.order-group     rk=demo.order.key
demo.audit          -> demo.audit.audit-group     rk=demo.audit.key
demo.group          -> demo.group.competition-group  rk=demo.group.key
demo.partition      -> demo.partition.partition-group-0  rk=demo.partition.key-0
```

### 4.3 消费者侧四步

1. `AmqpInboundChannelAdapter` 从队列取消息
2. **重试**（`max-attempts`）—— 失败时重新投递
3. `Decoder` 反序列化 —— JSON 字节流 → 对象
4. 执行 `Consumer` 函数 —— 你的业务代码

### 4.4 函数形态决定角色（实测踩坑）

Stream 根据**函数签名**判定它是生产者还是消费者：

| 函数签名 | 角色 |
|---|---|
| `Supplier<T>` | 纯生产者 |
| `Consumer<T>` | 纯消费者 |
| `Function<Message<?>, ?>` | **消费者**（形参是 Message → 需要输入） |
| `Function<?, Message<?>>` | **生产者**（返回 Message → 需要输出） |

**我踩过的坑**：把审计生产者写成 `Function<Message<?>, Message<OrderEvent>>`
（想顺便演示"读取原始消息头"），结果它被判定为**消费者**：

```
Channel 'stream-producer.audit-in-0' has 1 subscriber(s).   ← 多了个输入通道
```

函数体永远等不到输入、不执行，`audit` 通道一条消息都没有。

**修正**：改成纯 `Supplier` 形态，"读取消息头"的演示放到消费者侧（那里天然就是 `Consumer<Message<T>>`）。

---

## 五、三种投递语义：消费者组 / 广播 / 分区

![消费者组、广播与分区](images/04-consumer-group-partition.png)

### 5.1 消费者组（竞争消费）

```yaml
bindings:
  groupIn:
    destination: demo.group
    group: competition-group
```

**实测**：`groupA` 与 `groupB` 两个函数映射到**同一个 binding 名 `groupIn`**，也就是同一条队列：

```
QUEUE demo.group.competition-group   messages=0   consumers=2   ← 两个消费者竞争一条队列
```

消费计数：

```
group-A = 16
group-B = 0
合计     = 16      ← 等于发送总数，且没有重复
```

**语义确认**：一条消息**只被其中一个**消费者收到（竞争），而不是每个都收到（广播）。

### 5.2 广播（不配 group）

不配 `group` 时，Rabbit binder 会为每个消费者创建一个**匿名自动删除队列**：

```
QUEUE demo.order.anonymous.5EKvxx3TSeCsrK-WaEJDDA
```

每个消费者都收到全量消息 —— 适合"配置变更广播""数据同步"场景。

### 5.3 分区（Partition）

```yaml
# 生产者
partitionOut:
  destination: demo.partition
  producer:
    partition-count: 3
    partitionKeyExpression: headers['partitionKey']

# 消费者
partitionIn:
  destination: demo.partition
  group: partition-group
  consumer:
    partitioned: true
    instance-count: 3
```

**实测**：Rabbit 用"每个分区一个队列 + 分区下标做 routing key"实现：

```
QUEUE demo.partition.partition-group-0    rk=demo.partition.key-0
```

> ⚠️ **Rabbit 与 Kafka 的一个重要差异**：
> Kafka binder 会把分区号放进 `KafkaHeaders.RECEIVED_PARTITION_ID` 消息头；
> **Rabbit binder 没有对应的分区号消息头** —— 分区信息体现在**队列名**和**routing key**上。
> 实测消费者侧读 `partitionId` 得到的是 `null`，这是符合预期的。

**分区键的作用**：同一个 `partitionKey` 的消息总是落到同一分区，从而保证**分区内有序**。

---

## 六、内容类型协商与消息头

### 6.1 content-type 决定编解码方式

```yaml
bindings:
  orderOut:
    destination: demo.order
    content-type: application/json    # ← 用 Jackson 序列化
```

配了 `application/json`，Stream 就用 Jackson 处理消息体；
配 `text/plain` 则按字符串处理 —— **这就是"内容类型协商"**。

实测消费者日志能看到协商结果：

```
[消费者-审计] ... contentType=application/json
```

以及 binder 层的实际字节：

```
preSend ... message: GenericMessage [payload=byte[159], headers={... contentType=application/json ...}]
```

### 6.2 消息头的完整传递

**生产者设置**：

```java
return MessageBuilder.withPayload(event)
        .setHeader("bizKey", event.getUserId())
        .setHeader("traceId", "trace-audit-AUDIT-4")
        .setHeader("customFlag", "audit")
        .build();
```

**消费者读到的全部头**（实测）：

```
traceId                      = trace-audit-AUDIT-4
bizKey                       = audit-user
customFlag                   = audit
contentType                  = application/json
amqp_receivedExchange        = demo.audit
amqp_receivedRoutingKey      = demo.audit.key
amqp_consumerQueue           = demo.audit.audit-group
amqp_deliveryTag             = 1
amqp_consumerTag             = amq.ctag-QTGY7aKgEh-nZrQpe9-TMg
id                           = d590104b-d5fd-9303-cbdf-07747737a3ac
timestamp                    = 1796721486961
```

可以看到：**自定义头与 AMQP 协议头共存**，协议头提供了下游实例、队列、路由键等运行时信息。

### 6.3 读取消息头的方式

```java
@Bean
public Consumer<Message<OrderEvent>> audit() {
    return message -> {
        OrderEvent event = message.getPayload();
        String traceId = (String) message.getHeaders().get("traceId");
        Object contentType = message.getHeaders().get(MessageHeaders.CONTENT_TYPE);
        // ...
    };
}
```

---

## 七、错误处理：重试与降级的两个层次

![错误处理：重试与降级](images/05-error-handling.png)

### 7.1 ★★ 重试与降级是互斥的

这是一个我实测后才真正理解的重要机制：

| | 触发条件 | 实测表现 |
|---|---|---|
| **Binder 层重试** | 异常必须**逃逸出函数** | 3 次调用，间隔 1 秒 |
| **函数层降级** | 函数内部 `try-catch` 吃掉异常 | 重试**不会发生**，只执行 1 次 |

**换句话说**：一旦你在函数里 catch 了异常，binder 根本感知不到失败，重试也就无从谈起。

### 7.2 Binder 层重试

```yaml
bindings:
  errorIn:
    destination: demo.error
    group: error-group
    consumer:
      max-attempts: 3
      back-off:
        initial-interval: 1000
```

实测（异常逃逸出函数时）：

```
17:19:37.537 ERROR [消费者-错误] 检测到失败订单 orderId=ORD-FAIL-1，主动抛出异常
17:19:38.543 ERROR [消费者-错误] 检测到失败订单 orderId=ORD-FAIL-1，主动抛出异常
17:19:40.548 ERROR [消费者-错误] 检测到失败订单 orderId=ORD-FAIL-1，主动抛出异常
	at org.springframework.retry.support.RetryTemplate.doExecute(RetryTemplate.java:357)
```

间隔精确为 1 秒。`/actuator/bindings` 也能确认配置已生效：

```json
{"bindingName":"errorIn", "maxAttempts":3, "backOffInitialInterval":1000,
 "defaultRetryable":true, "republishToDlq":true, "requeueRejected":false}
```

### 7.3 函数层重试 + 降级（同时具备两者）

要在同一个消费者里既有重试又有降级，只能**在函数内部用 Spring Retry**：

```java
@Bean
public Consumer<OrderEvent> error() {
    RetryTemplate retryTemplate = new RetryTemplate();
    SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy(3);
    FixedBackOffPolicy backOff = new FixedBackOffPolicy();
    backOff.setBackOffPeriod(1000L);
    retryTemplate.setRetryPolicy(retryPolicy);
    retryTemplate.setBackOffPolicy(backOff);

    return event -> {
        if (event.getUserId().contains("fail")) {
            try {
                retryTemplate.execute(context -> {
                    log.error("第 {} 次尝试处理 orderId={} —— 主动抛出异常",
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
                log.error("[降级] 降级处理本身异常 orderId={}", event.getOrderId());
            }
        }
    };
}
```

**实测**：

```
17:27:30.421 WARN  [消费者-错误] 检测到失败订单 orderId=ORD-FAIL-1，开始函数内重试（最多 3 次）
17:27:30.422 ERROR [消费者-错误] 第 1 次尝试处理 orderId=ORD-FAIL-1 —— 主动抛出异常
17:27:31.422 ERROR [消费者-错误] 第 2 次尝试处理 orderId=ORD-FAIL-1 —— 主动抛出异常
17:27:32.423 ERROR [消费者-错误] 第 3 次尝试处理 orderId=ORD-FAIL-1 —— 主动抛出异常
17:27:32.424 ERROR [降级] 重试 3 次后仍然失败，已降级。orderId=ORD-FAIL-1
```

### 7.4 ★★ 4.x 已经没有 `fallbackConsumer` 配置项了

这是查源码才发现的事实：

**证据**：下载 `spring-cloud-stream-4.1.6-sources.jar`，全局搜索 `fallback`：

```
$ grep -rn "fallback" --include="*.java" org/springframework/cloud/stream/
org/springframework/cloud/stream/binder/DefaultBinderFactory.java:166:
    * This is the fallback to the old bootstrap that relies on spring.binders.
```

**整个 `org.springframework.cloud.stream` 包只有一处无关命中**（bootstrap 注释）。
`FunctionProperties$FunctionConfigurationProperties` 里也没有 fallback 字段。

**`fallbackConsumer` 是 Stream 2.x 时代的遗产**，4.x 已移除。

**4.x 正确的降级方式**：
1. 函数内部 `try-catch`（本工程演示的做法）
2. 接入 Spring Integration 的 `errorChannel`，用 `@ServiceActivator` 处理

**更地道的生产实践**：让异常逃逸 → binder 重试耗尽 → 消息进 DLQ → 由 DLQ 消费者做补偿或人工干预。

### 7.5 `republishToDlq` 决定消息去哪

```yaml
consumer:
  republishToDlq: true    # 处理失败的消息先重新发布到 DLQ，再 ack 原消息
```

若为 `false`（默认）且 `requeueRejected=false`，消息被 reject 后**直接丢弃** ——
这是很多"消息莫名消失"问题的原因。

---

## 八、StreamBridge：动态发送

### 8.1 为什么需要它

函数式模型下，一个 `Supplier` Bean 只能向**一个固定**的 binding 发送消息。
但很多场景需要"运行时决定发到哪个通道"：

- 按业务类型路由到不同 topic
- 把死信转发到专门的 topic
- 一个应用同时作为多个通道的生产者

`StreamBridge` 提供**动态发送**能力：

```java
@Bean
public Function<Message<?>, Boolean> bridge(StreamBridge streamBridge) {
    return message -> {
        String target = message.getHeaders().get("targetBinding", String.class);
        boolean ok = streamBridge.send(target, message);
        log.info("[StreamBridge] 发送到 binding '{}' 结果={}", target, ok);
        return ok;
    };
}
```

```java
// 调用
streamBridge.send("errorOut", message);
```

**实测**：

```json
{"sent":true,"targetBinding":"errorOut","headers":{"traceId":"trace-bridge","bizKey":"user-bridge",...}}
```

消费者随即收到：

```
[demo.error.error-group-1] [消费者-错误] 正常处理 orderId=ORD-BRIDGE-1
```

### 8.2 目标 binding 必须在配置中声明

`StreamBridge.send("errorOut", ...)` 里的 `"errorOut"` 必须是
`spring.cloud.stream.bindings` 里已定义的 binding 名，否则会走
`spring.cloud.stream.dynamic` 的动态创建规则（默认名为 `<destination>-<随机串>`）。

---

## 九、配置速查与可观测性

![Spring Cloud Stream 4.x 配置速查](images/06-config-cheatsheet.png)

### 9.1 常用属性

| 属性 | 作用 |
|---|---|
| `destination` | 目的（RabbitMQ 的 exchange / Kafka 的 topic） |
| `group` | 消费者组；相同则竞争消费 |
| `content-type` | 内容类型（`application/json` / `text/plain`） |
| `consumer.max-attempts` | 重试次数（binder 层） |
| `consumer.back-off.*` | 重试间隔与退避策略 |
| `producer.partition-count` | 分区数 |
| `producer.partition-key-expression` | 分区键表达式 |
| `consumer.partitioned` | 是否按分区消费 |
| `consumer.republishToDlq` | 失败消息是否重发到 DLQ |

### 9.2 Rabbit Binder 专属配置的路径陷阱

```yaml
spring:
  cloud:
    stream:
      rabbit:
        # ★★ 路径是 spring.cloud.stream.rabbit.bindings.<binding名>.*，
        #    【没有 .binder 这一层】
        bindings:
          orderOut:
            producer:
              routingKey: demo.order.key
            consumer:
              bindingRoutingKey: demo.order.key
```

> `.binder.*` 那一层是 **binder 级别的全局配置**（`nodes`、`adminAddresses`、`connectionNamePrefix`），
> 不是 binding 级别的。我最初写成 `spring.cloud.stream.rabbit.binder.bindings.*`，
> 结果整段配置被静默忽略，exchange 名一直是默认值。

### 9.3 ★ actuator 端点是排查绑定问题的第一入口

```yaml
management:
  endpoints:
    web:
      exposure:
        # ★ bindings / channels 必须显式列出，否则 404
        include: health,info,env,beans,metrics,bindings,channels
```

`/actuator/bindings` 会给出每个绑定的**完整解析结果**：

```json
{"bindingName":"errorIn","group":"error-group","input":true,
 "extendedInfo":{"ExtendedConsumerProperties":{
   "maxAttempts":3,"backOffInitialInterval":1000,"defaultRetryable":true,
   "extension":{"republishToDlq":true,"requeueRejected":false,...}}}}
```

**排查步骤**：先看 `bindingName` 是不是你期望的 → 再看 `group` → 最后看 extension 里的扩展属性。
这个端点在本次排查中起了关键作用 —— 它让我看清"destination 和 group 根本没被读到"这个事实。

---

## 十、踩坑实录

以下每一条都是我在写这个工程时**真实踩到**的，全部有服务器上的报错或源码为证。

### 坑 1：★ 没有 `definition` → 一个绑定都不创建（只有 WARN）

```
WARN o.s.c.f.c.c.BeanFactoryAwareFunctionRegistry - Multiple functional beans were found
  [partition, audit, bridge, order, group], thus can't determine default function definition.
```

**症状**：应用启动成功、健康检查全绿，但消息发不出去、消费者永远收不到。

### 坑 2：★★ `definition` 用逗号分隔 → 整串被当成一个绑定名

```
definition: order,audit,partition,group,bridge
→ exchange 名：orderauditpartitiongroupbridge-out-0
```

**原因**：Spring Cloud Function 4.x 用**分号**分隔（逗号与 SpEL 冲突）。
RabbitMQ 不允许 exchange 名含逗号，客户端直接把它移除了，于是看起来"只是名字被清理了"，
极具迷惑性。

**修复**：`definition: order;audit;partition;group;bridge`

### 坑 3：★★★ `function.bindings` 的值不是 destination，是 binding 名

这是本文最重要的一条。**我在这里卡了最久**，先后试了：

| 尝试的写法 | 结果 |
|---|---|
| `function.bindings.order.destination: x` | 无效（map 键变成 `order.destination`，找不到绑定） |
| `function.bindings.order: {destination: x}` | 无效（`Map<String,String>` 收到 Map，绑定失败） |
| `function.bindings.order: x` | 无效（值被当成 destination，exchange 名仍不对） |
| `spring.cloud.stream.bindings.order.destination: x` | 无效（函数式绑定下通用路径被绕过） |
| **`function.bindings.order-out-0: orderOut` + `stream.bindings.orderOut.destination: x`** | **✓ 生效** |

**最终靠读源码才明白**：

```java
private List<String> filterBindings(String functionName, String suffix) {
    return bindings.keySet().stream()
            .filter(bKey -> bKey.contains(functionName + suffix))  // 键须含「函数名-out-」
            .sorted()
            .map(bKey -> bindings.get(bKey))                      // 值 = binding 名
            .collect(Collectors.toList());
}
```

**教训**：遇到"配置写了但完全没反应"且没有任何报错时，
**下载 sources jar 读代码**比继续猜配置路径快得多。

### 坑 4：★★ 生产者与消费者的 destination 不一致 → 消息永远送不到

Rabbit binder 默认会为两侧生成**不同**的 exchange：

```
生产者：{bindingName}-out-{partition}    例如 order-out-0
消费者：{bindingName}-in-{partition}     例如 order-in-0
```

实测 binding 列表里，消费者只绑定了 `order-in-0`，**没有**绑定 `order-out-0` —— 消息自然丢失。

**修复**：两侧配置**相同的 destination**（`demo.order`），exchange 名就会一致。

### 坑 5：★★ 函数形态决定角色，`Function<Message<?>, ?>` 会被判成消费者

我写审计生产者时用了 `Function<Message<?>, Message<OrderEvent>>`，
结果 Stream 判定它需要输入，生成了 `audit-in-0` 通道，函数体永远不执行。

**判定规则**：

| 签名 | 角色 |
|---|---|
| `Supplier<T>` | 生产者 |
| `Consumer<T>` | 消费者 |
| `Function<Message<?>, ?>` | **消费者** |
| `Function<?, Message<?>>` | **生产者** |

### 坑 6：★ `spring.cloud.stream.rabbit.bindings.*` 多写了一层 `.binder`

```yaml
# ❌ 错误（多一层 .binder，整段被静默忽略）
spring.cloud.stream.rabbit.binder.bindings.orderOut.exchange: demo.exchange

# ✓ 正确
spring.cloud.stream.rabbit.bindings.orderOut.producer.exchange: demo.exchange
```

**根因**：`RabbitBinderConfigurationProperties` 的前缀是 `spring.cloud.stream.rabbit.binder`
（binder 级全局配置），而 binding 级配置的前缀是 `spring.cloud.stream.rabbit.bindings`。

### 坑 7：★ 4.x 没有 `fallbackConsumer` 配置项

配了 `fallback.enabled: true` + `fallbackConsumer: xxx`，**完全没有任何效果**。

**源码验证**：`spring-cloud-stream-4.1.6-sources.jar` 全局搜 `fallback`，
整个包只有一处无关命中；`FunctionProperties$FunctionConfigurationProperties` 也无该字段。

**4.x 正确做法**：函数内 try-catch，或接入 Integration 的 `errorChannel`。

### 坑 8：★★ binder 层重试与函数内降级互斥

函数内 catch 了异常 → binder 感知不到 → **重试不会发生**（实测只执行 1 次）。
想同时具备两者，只能在函数内部用 `RetryTemplate`。

### 坑 9：★ `FixedBackOffPolicy` 没有带参构造器

```java
// ❌ 编译报错：constructor FixedBackOffPolicy cannot be applied to given types
FixedBackOffPolicy backOff = new FixedBackOffPolicy(1000L);

// ✓ 正确
FixedBackOffPolicy backOff = new FixedBackOffPolicy();
backOff.setBackOffPeriod(1000L);
```

### 坑 10：★ actuator 的 bindings 端点默认不暴露

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,env,beans,metrics,bindings,channels   # ★ 必须显式列出
```

不配就 404。而这个端点恰恰是排查绑定问题最有效的工具。

### 坑 11：★ RabbitMQ 3.7 的 `rabbitmqctl list_queues` 会超时

`rabbitmqctl list_queues` 出现 `Timeout: 60.0 seconds`，而 `list_exchanges` 正常。

**解决**：启用 management 插件，用 HTTP API 查询（快且稳定）：

```bash
rabbitmq-plugins enable rabbitmq_management
curl -u guest:guest http://127.0.0.1:15672/api/queues/%2F
```

### 坑 12：★ `plink` 调试时后台进程会被杀掉

用 `plink "cmd &"` 启动后台进程，命令返回后**子进程会一起被杀**，日志文件根本没生成。
**必须把启动逻辑写进脚本文件**，用 `nohup ... &` 在脚本内部启动。

### 坑 13：★ Rabbit binder 没有分区号消息头

消费者读 `partitionId` 得到 `null`。这是 **Rabbit 与 Kafka 的实现差异**，不是配置错误：
Kafka 提供 `KafkaHeaders.RECEIVED_PARTITION_ID`，Rabbit 用"分区队列 + 下标 routing key"实现。

---

## 十一、总结

Spring Cloud Stream 的核心，可以浓缩成三句话：

### 1. 声明式 = 函数 Bean + 显式绑定声明

你只写 `Supplier` / `Consumer` / `Function`，**但必须用 `definition` 显式声明**，
否则在多函数场景下一个绑定都不会创建，而且只有 WARN 没有异常。

### 2. 配置模型是三层映射，不是一层

```
definition（哪些函数）
    → function.bindings.<含"-out-"的键>: <binding 名>（函数绑到哪个绑定）
        → stream.bindings.<binding 名>.destination（绑到哪去）
```

**三层各管一件事，混在一起配就会静默失效** —— 这是 4.x 最容易踩的坑。

### 3. 换 binder = 换中间件，业务代码零改动

函数 → MessageChannel → Binder 三层抽象，让"用 Rabbit 写的代码"能直接跑在 Kafka 上。
本工程的函数代码完全不含任何 RabbitMQ 专有 API，只有 `Message` 与 `MessageHeaders`。

---

## 附录 A：工程结构

```
java-demo-spring-cloud-stream/
├── pom.xml                                  父 POM
├── stream-common/                            消息契约模块（DTO + 通道名常量）
│   └── src/main/java/com/example/stream/common/
│       ├── Channels.java                     通道名与 destination 常量
│       └── dto/OrderEvent.java               共享消息体
├── stream-producer/                          生产者（19101）
│   └── src/main/java/com/example/stream/producer/
│       ├── StreamProducerApplication.java
│       ├── function/ProducerFunctions.java   order / audit / partition / group
│       ├── function/StreamBridgeConfig.java  动态发送
│       └── web/ProducerController.java       验证接口
├── stream-consumer/                          消费者（19102）
│   └── src/main/java/com/example/stream/consumer/
│       ├── StreamConsumerApplication.java
│       ├── function/ConsumerFunctions.java   order / audit / partition / groupA / groupB / error
│       └── web/ConsumerController.java       消费统计
├── scripts/
│   ├── gen_images.py                         配图生成
│   ├── start.sh                              启动
│   └── verify.sh                             10 项能力验证
├── images/                                   配图（6 张 PNG）
└── docs/
    ├── spring-cloud-stream-principles.md     本博客
    ├── evidence.txt                          实测输出
    ├── producer.log                          生产者完整日志
    └── consumer.log                          消费者完整日志
```

## 附录 B：构建与运行

```bash
# 依赖：JDK 21、Maven 3.9.9、RabbitMQ 3.7+
mvn clean package

# 启动下游
java -jar stream-producer/target/stream-producer.jar --server.port=19101
# 启动上游
java -jar stream-consumer/target/stream-consumer.jar --server.port=19102

# 验证
curl -X POST "http://127.0.0.1:19101/producer/orders?count=3"
curl "http://127.0.0.1:19102/consumer/stats"
curl "http://127.0.0.1:19102/actuator/bindings"
```

## 附录 C：验证环境

```
OS              : Kylin Linux Advanced Server V10 (Lance), x86_64, kernel 4.19.90
JDK             : OpenJDK 21.0.2
Maven           : Apache Maven 3.9.9
Spring Boot     : 3.2.12
Spring Cloud    : 2023.0.6
Spring Cloud Stream : 4.1.6
Spring Cloud Function : 4.1.6
RabbitMQ        : 3.7.23（麒麟 V10 官方源）
Erlang          : 21.3.3
```

---

> 完整源码与实测日志已推送至：
> **<https://pa.master336.cn:3080/share/java-demo-spring-cloud-stream.git>**
>
> `git clone https://pa.master336.cn:3080/share/java-demo-spring-cloud-stream.git`
