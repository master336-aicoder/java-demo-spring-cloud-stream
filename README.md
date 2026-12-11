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

---

# 关于作者

> 源码猿（master336）—— 一个把「踩过的坑」写成「别人脚下的路」的技术作者。

## 一句话介绍

**源码猿（master336）**，现就职于**某公司**，担任**高级技术架构师 / 产品售前专家**（腾讯云开发者社区认证）。长期深耕 Java 后端与分布式架构，近年将主要精力投向 **AI Agent、大模型私有化部署与工程化落地**，坚持用「能跑通、可复现、讲原理」的标准写每一篇文章。

## 身份与平台

| 平台 | 主页 | 身份 / 荣誉 |
| --- | --- | --- |
| CSDN 博客 | [master336.blog.csdn.net](https://master336.blog.csdn.net) | 人工智能领域**新星创作者**，原力等级 **298**，累计获赞 **461** 次、评论 **86** 条 |
| 腾讯云开发者社区 | [cloud.tencent.com/developer/user/1558800](https://cloud.tencent.com/developer/user/1558800) | 认证作者 · 某公司｜高级技术架构师、产品售前专家 |

## 技术视野

作者的写作版图横跨「从底层到应用、从传统工程到 AI 原生」的完整链路：

- **后端与架构**：Java、Spring / SpringBoot / SpringCloud、微服务架构、Maven
- **数据与存储**：MySQL、Redis、PostgreSQL、Greenplum、GaussDB、ETL 与大数据处理
- **运维与基础设施**：Linux、Nginx、操作系统、网络协议（TCP/UDP、HTTP/HTTPS、OSI 七层模型）、RabbitMQ
- **前端与客户端**：JavaScript、CSS、Vue.js、HTML、Android、微信小程序
- **AI 与智能化**：机器学习、NLP、图像处理、数据分析、AIGC
- **AI 工程化（近期主线）**：AI Agent 架构与多智能体协同、Ollama / ComfyUI 私有大模型部署、MCP 协议、Skill 资产化、大模型评测与上下文召回

## 写作风格

不同于「Hello World 式」的速食教程，作者的文章有三个鲜明特点：

1. **讲透原理** —— 不满足于告诉你「怎么做」，更在意解释「为什么这么做」；
2. **给出可落地的工程** —— 完整目录结构、核心代码、硬件选型、避坑清单，拿来就能改；
3. **有数据、有出处** —— 明确区分哪些是实测、哪些是预测、哪些不可横向比较，拒绝拍脑袋结论。

近期在腾讯云开发者社区连续产出《用 CodeArts 把一个自托管云相册真正做完》《Ollama 私有大模型部署与生态配置完全指南》《从零构建 AI Agent：一份写给工程师的深度开发指南》《一次讲透 HTTP 与 HTTPS》等长文，几乎保持日更节奏。

## 联系方式

- CSDN：[https://master336.blog.csdn.net](https://master336.blog.csdn.net)
- 腾讯云开发者社区：[https://cloud.tencent.com/developer/user/1558800](https://cloud.tencent.com/developer/user/1558800)

---

## ☕ 支持作者

看到这里，说明你已经陪我读到了文章的最后。

如果这些文字曾经帮你**少踩一个坑、少熬一个夜、少走一次弯路**，那它就是有价值的。写作这件事，靠的不只是兴趣，还有一台够用的机器、几个付费的实验环境、以及愿意花在查证与实测上的时间。

**你的每一份支持，都会变成下一篇文章里的一个真实实验、一次更深入的拆解。**

> 不用有压力 —— 一杯咖啡的钱，就足够让我开心很久。
> 当然，一个点赞、一条评论、一次转发，同样是最好的鼓励。

### 打赏渠道

<div align="center">

| 微信支付 | 支付宝 |
| :---: | :---: |
| ![微信支付二维码](images/wx.png) | ![支付宝二维码](images/zfb.jpg) |
| *推荐使用微信支付* | *支持信用卡 / 花呗付款* |

</div>

### 不打烊的支持方式

如果不方便打赏，下面这些同样珍贵：

- 👍 **点赞** —— 让更多人看到这篇内容
- ⭐ **收藏** —— 下次要用时能第一时间找到
- 💬 **评论** —— 你的问题常常是下一篇选题的起点
- 🔗 **转发** —— 把有用的东西分享给需要的朋友

感谢每一位读到这里的人。我们下篇文章见。

---

*Made with ❤️ by 源码猿（master336）*
