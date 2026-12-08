# java-demo-spring-cloud-stream

Spring Cloud Stream 深度实践：可运行示例 + 深度技术博客。

配套博客：**[docs/spring-cloud-stream-principles.md](docs/spring-cloud-stream-principles.md)**

---

## 一、工程简介

本工程是一个基于 **真实 RabbitMQ broker** 的 Spring Cloud Stream 演示项目，
把 Stream 的每一个关键机制都做成**可观测、可验证**的代码：

- 函数式绑定（Function / Consumer / Supplier）与 binding 名映射
- 六类扩展点：拦截器、编解码、错误处理、重试、降级、StreamBridge
- 三种投递语义：消费者组（竞争）、无组（广播）、分区
- 内容类型协商与消息头完整传递
- 启动拓扑在 RabbitMQ 中的真实映射（exchange / queue / routing key）

### 技术栈

| 组件 | 版本 |
|---|---|
| JDK | 21.0.2 |
| Spring Boot | 3.2.12 |
| Spring Cloud | 2023.0.6 |
| Spring Cloud Stream | 4.1.6 |
| Spring Cloud Function | 4.1.6 |
| RabbitMQ | 3.7.23（麒麟 V10 官方源） |
| Maven | 3.9.9 |

### 验证环境

```
OS   : Kylin Linux Advanced Server V10 (Lance), x86_64, kernel 4.19.90
JDK  : OpenJDK 21.0.2
Maven: Apache Maven 3.9.9
```

---

## 二、快速开始

```bash
# 1. 构建
mvn clean package

# 2. 启动生产者（19101）
java -jar stream-producer/target/stream-producer.jar --server.port=19101

# 3. 启动消费者（19102）
java -jar stream-consumer/target/stream-consumer.jar --server.port=19102

# 4. 验证
curl -X POST "http://127.0.0.1:19101/producer/orders?count=3"
curl "http://127.0.0.1:19102/consumer/stats"
curl "http://127.0.0.1:19102/actuator/bindings"
```

或使用脚本：

```bash
bash scripts/start.sh      # 启动两个服务并等待就绪
bash scripts/verify.sh     # 10 项能力验证
```

### 端口

| 端口 | 进程 | 说明 |
|---|---|---|
| 19001 | RabbitMQ | 消息中间件（默认） |
| 19101 | stream-producer | 生产者 |
| 19102 | stream-consumer | 消费者 |

---

## 三、演示的能力清单

`scripts/verify.sh` 覆盖以下能力，全部为服务器实测结果（见 `docs/evidence.txt`）：

| # | 能力 | 实测结果 |
|---|---|---|
| 1 | 绑定建立 | `Creating binder: rabbit`，无多函数定义警告 |
| 2 | RabbitMQ 拓扑 | exchange `demo.order` 等由生产者与消费者共用 |
| 3 | 绑定解析 | `/actuator/bindings` 显示 bindingName / group / destination |
| 4 | 跨进程消息传递 | 消费者统计 `{"order":9,"group-A":9,"audit":9}` |
| 5 | 消息头传递 | traceId / bizKey / customFlag / contentType 全部可见 |
| 6 | 消费者组竞争 | `consumers=2`，A=16 / B=0，合计 16（不重复） |
| 7 | 分区消费 | `demo.partition.partition-group-0`，routing key 带下标 |
| 8 | 重试 | 3 次尝试，间隔 1 秒，RetryTemplate 栈可见 |
| 9 | 降级 | 重试耗尽后进入 recoverer，日志确认 |
| 10 | StreamBridge | 动态发送到指定 binding，消费者收到 |

---

## 四、博客要点速览

- **三层抽象**：Function → Binding → MessageChannel → Binder
- **函数式绑定的配置模型**（本文核心）：
  `definition`（哪些函数）→ `function.bindings.<含"-out-"的键>: <binding名>` → `stream.bindings.<binding名>.destination`
- **destination 必须两侧一致**，否则 exchange 名不同、消息送不到
- **函数形态决定角色**：`Function<Message<?>, ?>` 会被判成消费者
- **三种投递语义**：消费者组（竞争）/ 无组（广播）/ 分区
- **重试与降级互斥**：函数内 catch 了异常，binder 就感知不到失败
- **4.x 已无 `fallbackConsumer`**（源码验证），降级要自己实现
- **13 个真实踩坑**（附服务器真实报错与源码依据）

---

## 五、文档

| 文件 | 说明 |
|---|---|
| `docs/spring-cloud-stream-principles.md` | 深度技术博客 |
| `docs/evidence.txt` | 实测输出 |
| `docs/producer.log` | 生产者完整日志 |
| `docs/consumer.log` | 消费者完整日志 |
| `images/` | 博客配图（6 张 PNG） |

---

## 六、仓库地址

```
https://pa.master336.cn:3080/share/java-demo-spring-cloud-stream.git
```
