"""生成 Spring Cloud Stream 博客的架构配图。"""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
import matplotlib.patches as mpatches

plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei"]
plt.rcParams["axes.unicode_minus"] = False
plt.rcParams["figure.dpi"] = 130
plt.rcParams["savefig.dpi"] = 130

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "images")
os.makedirs(OUT, exist_ok=True)

C_MAIN = "#1f4e79"
C_MAIN_L = "#dce9f7"
C_ACCENT = "#c55a11"
C_ACCENT_L = "#fbe5d6"
C_GREEN = "#2e7d32"
C_GREEN_L = "#e3f2e0"
C_PURPLE = "#6a1b9a"
C_PURPLE_L = "#f0e4f7"
C_RED = "#c0392b"
C_RED_L = "#fdecea"
C_GRAY = "#5a5a5a"
C_BORDER = "#2c3e50"
C_GRAY_L = "#f0f0f0"
C_TEAL = "#00695c"
C_TEAL_L = "#e0f2f1"


def box(ax, x, y, w, h, text, fc, ec, fs=10, bold=False, tc="#1a1a1a", radius=0.012, lw=1.4):
    p = FancyBboxPatch((x, y), w, h,
                       boxstyle=f"round,pad=0,rounding_size={radius}",
                       linewidth=lw, edgecolor=ec, facecolor=fc, zorder=2)
    ax.add_patch(p)
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center",
            fontsize=fs, color=tc, zorder=3,
            fontweight="bold" if bold else "normal", linespacing=1.5)
    return x + w / 2, y + h / 2


def arrow(ax, p1, p2, label="", color=C_BORDER, style="-|>", lw=1.6, rad=0.0,
          fs=8.5, lcolor=None, ls="-", zorder=1):
    ax.add_patch(FancyArrowPatch(p1, p2, arrowstyle=style, mutation_scale=13,
                                 linewidth=lw, color=color, zorder=zorder,
                                 linestyle=ls, connectionstyle=f"arc3,rad={rad}"))
    if label:
        mx, my = (p1[0] + p2[0]) / 2, (p1[1] + p2[1]) / 2
        if abs(p2[0] - p1[0]) > abs(p2[1] - p1[1]):
            my += 0.026
        else:
            mx += 0.028
        ax.text(mx, my, label, ha="center", va="center", fontsize=fs,
                color=lcolor or color, zorder=4,
                bbox=dict(boxstyle="round,pad=0.22", fc="white", ec="none", alpha=0.93))


def new_ax(w=12, h=7):
    fig, ax = plt.subplots(figsize=(w, h))
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    return fig, ax


def save(fig, name):
    path = os.path.join(OUT, name)
    fig.savefig(path, bbox_inches="tight", facecolor="white", pad_inches=0.28)
    plt.close(fig)
    print("saved:", name)


# ============================================================
# 图 1：三层抽象（Binding / MessageChannel / Binder）
# ============================================================
def fig1():
    fig, ax = new_ax(12.4, 7.6)
    ax.text(0.5, 0.975, "Spring Cloud Stream 的三层抽象",
            ha="center", va="center", fontsize=15, fontweight="bold", color=C_MAIN)

    layers = [
        (0.735, "① 应用层：函数式模型（Function / Consumer / Supplier）", C_MAIN, C_MAIN_L,
         "你写的代码：只声明要做什么，不关心怎么发"),
        (0.475, "② 绑定层：Binding —— destination / group / contentType", C_TEAL, C_TEAL_L,
         "Stream 负责把函数与通道关联起来（BindingService）"),
        (0.215, "③ 消息通道层：MessageChannel（Spring Integration）", C_ACCENT, C_ACCENT_L,
         "标准消息管道，与具体中间件无关"),
        (0.055, "④ Binder 层：把通道翻译成具体中间件的操作", C_GREEN, C_GREEN_L,
         "Rabbit / Kafka / Azure / SQS ... 由 binder 插件实现"),
    ]

    for y, title, ec, fc, desc in layers:
        box(ax, 0.03, y, 0.94, 0.115, "", fc, ec)
        ax.text(0.055, y + 0.078, title, ha="left", va="center",
                fontsize=10.6, fontweight="bold", color=ec)
        ax.text(0.055, y + 0.030, desc, ha="left", va="center",
                fontsize=8.6, color="#333333")

    # Binder 实现
    for i, (name, sub) in enumerate([
            ("RabbitMQ\nBinder", "spring-cloud-stream-\nbinder-rabbit"),
            ("Kafka\nBinder", "spring-cloud-stream-\nbinder-kafka"),
            ("Test\nBinder", "spring-cloud-stream-\ntest-binder（内存通道）")]):
        x = 0.115 + i * 0.275
        box(ax, x, -0.115, 0.215, 0.135, name + "\n" + sub,
            "#ffffff", C_GREEN, fs=8.2)
        arrow(ax, (x + 0.1075, 0.055), (x + 0.1075, 0.02), "", lw=1.3, color=C_GREEN)

    ax.text(0.5, 0.955, "—— 一次调用的完整抽象栈 ——",
            ha="center", va="center", fontsize=9, color=C_GRAY, style="italic")
    ax.text(0.5, -0.185,
            "★ 换中间件只需换 binder 依赖，业务代码零改动 —— 这就是 Stream 的核心价值",
            ha="center", va="center", fontsize=9.6, color=C_ACCENT, style="italic")

    save(fig, "01-abstraction-layers.png")


# ============================================================
# 图 2：函数式绑定的配置模型（本次最大的坑）
# ============================================================
def fig2():
    fig, ax = new_ax(12.4, 8.2)
    ax.text(0.5, 0.977, "函数式绑定的配置模型（4.x 最容易踩的坑）",
            ha="center", va="center", fontsize=15, fontweight="bold", color=C_MAIN)

    # 左：正确模型
    box(ax, 0.02, 0.305, 0.46, 0.625, "", C_GREEN_L, C_GREEN)
    ax.text(0.25, 0.898, "√ 正确写法", ha="center", va="center",
            fontsize=11, fontweight="bold", color=C_GREEN)

    ax.text(0.045, 0.855,
            "spring:\n"
            "  cloud:\n"
            "    function:\n"
            "      # ① 显式声明要绑定的函数（分号分隔）\n"
            "      definition: order;audit\n"
            "    stream:\n"
            "      function:\n"
            "        # ② 键含「函数名-out-」，值 = binding 名\n"
            "        bindings:\n"
            "          order-out-0: orderOut\n"
            "      bindings:\n"
            "        # ③ destination 在这里配，键 = binding 名\n"
            "        orderOut:\n"
            "          destination: demo.order",
            ha="left", va="top", fontsize=7.5, color="#1a1a1a", linespacing=1.5)

    # 右：错误模型
    box(ax, 0.52, 0.305, 0.46, 0.625, "", C_RED_L, C_RED)
    ax.text(0.75, 0.898, "× 错误写法（我踩过的）", ha="center", va="center",
            fontsize=11, fontweight="bold", color=C_RED)

    ax.text(0.545, 0.855,
            "spring:\n"
            "  cloud:\n"
            "    function:\n"
            "      # [错] 用逗号分隔 → 整串被当成一个绑定名\n"
            "      definition: order,audit\n"
            "    stream:\n"
            "      function:\n"
            "        bindings:\n"
            "          # [错] 这里写 destination → 永远不生效\n"
            "          order:\n"
            "            destination: demo.order\n"
            "          # [错] 扁平写法 → map 的键变成\n"
            "          #    \"order.destination\"，找不到绑定\n"
            "          order.destination: demo.order",
            ha="left", va="top", fontsize=7.5, color="#1a1a1a", linespacing=1.5)

    # 源码依据
    box(ax, 0.02, 0.012, 0.96, 0.275, "", C_GRAY_L, C_GRAY)
    ax.text(0.045, 0.262, "源码依据（spring-cloud-stream 4.1.6  StreamFunctionProperties）",
            fontsize=9.6, fontweight="bold", color=C_GRAY)
    ax.text(0.045, 0.128,
            "public List<String> getOutputBindings(String functionName) {\n"
            "    return this.filterBindings(functionName, \"-out-\");\n"
            "}\n"
            "private List<String> filterBindings(String functionName, String suffix) {\n"
            "    return bindings.keySet().stream()\n"
            "        .filter(bKey -> bKey.contains(functionName + suffix))   // ← 键须含「函数名-out-」\n"
            "        .sorted().map(bKey -> bindings.get(bKey))              // ← 值就是 binding 名\n"
            "        .collect(Collectors.toList()); }",
            ha="left", va="center", fontsize=6.9, color="#1a1a1a", linespacing=1.38)

    save(fig, "02-function-binding-config.png")


# ============================================================
# 图 3：一次消息的完整投递路径
# ============================================================
def fig3():
    fig, ax = new_ax(12.4, 8.4)
    ax.text(0.5, 0.977, "一次消息的完整投递路径（生产者 → RabbitMQ → 消费者）",
            ha="center", va="center", fontsize=15, fontweight="bold", color=C_MAIN)

    # 生产者侧
    box(ax, 0.02, 0.50, 0.26, 0.42, "", C_MAIN_L, C_MAIN)
    ax.text(0.15, 0.885, "生产者应用（19101）", ha="center", va="center",
            fontsize=10.2, fontweight="bold", color=C_MAIN)

    psteps = [
        ("① Supplier/Function Bean", "被 Spring 包装成 BindableProxyFactory", C_MAIN_L, C_MAIN),
        ("② Stream 组装 IntegrationFlow", "从 Channel 拉取消息", C_MAIN_L, C_MAIN),
        ("③ Encoder 序列化", "Jackson → JSON 字节流", C_MAIN_L, C_MAIN),
        ("④ RabbitProducer 投递", "发到 exchange + routing key", C_MAIN_L, C_MAIN),
    ]
    y = 0.795
    for name, desc, fc, ec in psteps:
        box(ax, 0.04, y, 0.22, 0.082, name + "\n" + desc, fc, ec, fs=7.4)
        y -= 0.098
        if y > 0.52:
            arrow(ax, (0.15, y + 0.016), (0.15, y), "", lw=1.3)

    # RabbitMQ 中间
    box(ax, 0.315, 0.44, 0.30, 0.48, "", C_GREEN_L, C_GREEN)
    ax.text(0.465, 0.885, "RabbitMQ 3.7.23", ha="center", va="center",
            fontsize=10.2, fontweight="bold", color=C_GREEN)
    box(ax, 0.335, 0.745, 0.26, 0.075, "exchange: demo.order\n(type=topic, durable=true)",
        "#ffffff", C_GREEN, fs=7.6)
    box(ax, 0.335, 0.615, 0.26, 0.075, "queue: demo.order.order-group\n(消费者组名后缀)",
        "#ffffff", C_GREEN, fs=7.6)
    box(ax, 0.335, 0.485, 0.26, 0.075, "binding: rk = demo.order.key",
        "#ffffff", C_GREEN, fs=7.6)
    arrow(ax, (0.465, 0.745), (0.465, 0.692), "投递", lw=1.4, color=C_GREEN, fs=7.6)
    arrow(ax, (0.465, 0.615), (0.465, 0.562), "路由", lw=1.4, color=C_GREEN, fs=7.6)

    # 消费者侧
    box(ax, 0.65, 0.50, 0.33, 0.42, "", C_PURPLE_L, C_PURPLE)
    ax.text(0.815, 0.885, "消费者应用（19102）", ha="center", va="center",
            fontsize=10.2, fontweight="bold", color=C_PURPLE)
    csteps = [
        ("⑤ AmqpInboundChannelAdapter", "从队列取消息", C_PURPLE_L, C_PURPLE),
        ("⑥ 重试（max-attempts）", "失败时重新投递", C_ACCENT_L, C_ACCENT),
        ("⑦ Decoder 反序列化", "JSON 字节流 → 对象", C_PURPLE_L, C_PURPLE),
        ("⑧ 执行 Consumer 函数", "你的业务代码", C_PURPLE_L, C_PURPLE),
    ]
    y = 0.795
    for name, desc, fc, ec in csteps:
        box(ax, 0.67, y, 0.29, 0.082, name + "\n" + desc, fc, ec, fs=7.4)
        y -= 0.098
        if y > 0.52:
            arrow(ax, (0.815, y + 0.016), (0.815, y), "", lw=1.3)

    # 跨进程箭头
    arrow(ax, (0.28, 0.73), (0.315, 0.73), "", lw=2.0, color=C_MAIN)
    arrow(ax, (0.615, 0.73), (0.65, 0.73), "", lw=2.0, color=C_GREEN)

    # 底部实测
    box(ax, 0.02, 0.035, 0.96, 0.375, "", "#fbfbfb", C_GRAY)
    ax.text(0.045, 0.385, "实测证据", fontsize=10, fontweight="bold", color=C_GRAY)
    ax.text(0.045, 0.305,
            "· 生产者侧（ProducerController#sendOrders）→   {\"requested\":3,\"sent\":3}\n"
            "· 消费者侧（ConsumerController#stats）→   {\"order\":9,\"group-A\":9,\"audit\":9}\n"
            "  ↑ 两个独立 JVM 进程（19101 / 19102）之间的真实消息传递\n"
            "· 服务端日志： [服务端] GET /api/users/1001  收到请求头 X-Trace-Id=...",
            ha="left", va="top", fontsize=8.4, color="#333333", linespacing=1.75)

    save(fig, "03-message-delivery-path.png")


# ============================================================
# 图 4：消费者组 vs 广播 vs 分区
# ============================================================
def fig4():
    fig, ax = new_ax(12.4, 7.8)
    ax.text(0.5, 0.975, "消费者组、广播与分区：三种投递语义",
            ha="center", va="center", fontsize=15, fontweight="bold", color=C_MAIN)

    # 消费者组（竞争消费）
    box(ax, 0.02, 0.53, 0.31, 0.40, "", C_MAIN_L, C_MAIN)
    ax.text(0.175, 0.895, "① 消费者组（竞争消费）", ha="center", va="center",
            fontsize=10.2, fontweight="bold", color=C_MAIN)
    box(ax, 0.045, 0.775, 0.26, 0.055, "exchange: demo.group", "#ffffff", C_MAIN, fs=7.6)
    box(ax, 0.045, 0.665, 0.26, 0.055, "queue: demo.group.competition-group", "#ffffff", C_MAIN, fs=7.0)
    box(ax, 0.045, 0.560, 0.125, 0.055, "groupA", "#ffffff", C_PURPLE, fs=8.4)
    box(ax, 0.185, 0.560, 0.125, 0.055, "groupB", "#ffffff", C_PURPLE, fs=8.4)
    arrow(ax, (0.175, 0.665), (0.107, 0.617), "", lw=1.3)
    arrow(ax, (0.175, 0.665), (0.247, 0.617), "", lw=1.3)
    ax.text(0.175, 0.545,
            "一条消息只被其中一个消费者收到\n实测：consumers=2，A=16 / B=0，合计 16（不重复）",
            ha="center", va="top", fontsize=7.6, color="#333333", linespacing=1.6)

    # 广播
    box(ax, 0.345, 0.53, 0.31, 0.40, "", C_ACCENT_L, C_ACCENT)
    ax.text(0.50, 0.895, "② 无 group（广播）", ha="center", va="center",
            fontsize=10.2, fontweight="bold", color=C_ACCENT)
    box(ax, 0.37, 0.775, 0.26, 0.055, "exchange: demo.order", "#ffffff", C_ACCENT, fs=7.6)
    box(ax, 0.37, 0.665, 0.26, 0.055, "每个消费者各建一个匿名队列", "#ffffff", C_ACCENT, fs=7.0)
    box(ax, 0.37, 0.560, 0.125, 0.055, "匿名队列 A", "#ffffff", C_GREEN, fs=7.6)
    box(ax, 0.505, 0.560, 0.125, 0.055, "匿名队列 B", "#ffffff", C_GREEN, fs=7.6)
    arrow(ax, (0.50, 0.665), (0.432, 0.617), "", lw=1.3)
    arrow(ax, (0.50, 0.665), (0.567, 0.617), "", lw=1.3)
    ax.text(0.50, 0.545,
            "每个消费者都收到全量消息\n实测队列名形如 demo.order.anonymous.XXXX",
            ha="center", va="top", fontsize=7.6, color="#333333", linespacing=1.6)

    # 分区
    box(ax, 0.67, 0.53, 0.31, 0.40, "", C_PURPLE_L, C_PURPLE)
    ax.text(0.825, 0.895, "③ 分区（Partition）", ha="center", va="center",
            fontsize=10.2, fontweight="bold", color=C_PURPLE)
    box(ax, 0.695, 0.775, 0.26, 0.055, "exchange: demo.partition", "#ffffff", C_PURPLE, fs=7.6)
    box(ax, 0.695, 0.665, 0.26, 0.048, "queue: ...partition-group-0", "#ffffff", C_PURPLE, fs=6.8)
    box(ax, 0.695, 0.600, 0.26, 0.048, "queue: ...partition-group-1", "#ffffff", C_PURPLE, fs=6.8)
    box(ax, 0.695, 0.535, 0.26, 0.048, "queue: ...partition-group-2", "#ffffff", C_PURPLE, fs=6.8)
    ax.text(0.825, 0.515,
            "同一分区键 → 同一分区 → 顺序保证\n★ Rabbit 用「分区队列 + 下标 routing key」实现",
            ha="center", va="top", fontsize=7.6, color="#333333", linespacing=1.6)

    # 底部对比表
    box(ax, 0.02, 0.035, 0.96, 0.44, "", "#fbfbfb", C_GRAY)
    ax.text(0.045, 0.445, "三者对比", fontsize=10, fontweight="bold", color=C_GRAY)
    rows = [
        ("维度", "消费者组", "无 group（广播）", "分区"),
        ("消息分发", "组内竞争，一条仅一个收到", "每个消费者都收到全量", "按分区键分发到指定分区"),
        ("队列名", "{destination}.{group}", "{destination}.anonymous.随机串", "{destination}.{group}-{n}"),
        ("典型用途", "负载均衡消费", "配置变更广播、数据同步", "顺序处理、并行扩容"),
    ]
    xcols = [0.045, 0.235, 0.505, 0.755]
    for i, row in enumerate(rows):
        y = 0.395 - i * 0.088
        for j, cell in enumerate(row):
            if i == 0:
                ax.text(xcols[j], y, cell, ha="left", va="center", fontsize=8.6,
                        fontweight="bold", color=C_MAIN)
            else:
                ax.text(xcols[j], y, cell, ha="left", va="center", fontsize=8.0,
                        color="#333333" if j == 0 else "#444444")

    save(fig, "04-consumer-group-partition.png")


# ============================================================
# 图 5：错误处理的两层机制
# ============================================================
def fig5():
    fig, ax = new_ax(12.4, 8.0)
    ax.text(0.5, 0.975, "错误处理：重试与降级的两个层次（实测互斥）",
            ha="center", va="center", fontsize=15, fontweight="bold", color=C_MAIN)

    # 上：binder 层
    box(ax, 0.02, 0.52, 0.46, 0.42, "", C_MAIN_L, C_MAIN)
    ax.text(0.25, 0.905, "① Binder 层重试（max-attempts）", ha="center", va="center",
            fontsize=10.4, fontweight="bold", color=C_MAIN)
    ax.text(0.045, 0.855,
            "· 配置：spring.cloud.stream.bindings.<name>\n"
            "    .consumer.max-attempts: 3\n"
            "    .consumer.back-off.initial-interval: 1000\n"
            "· 前提：异常必须【逃逸出函数】\n"
            "· 实测：3 次调用，间隔 1 秒\n"
            "  17:19:37  第 1 次抛异常\n"
            "  17:19:38  第 2 次抛异常\n"
            "  17:19:40  第 3 次抛异常",
            ha="left", va="top", fontsize=7.8, color="#1a1a1a", linespacing=1.62)

    # 下：函数层
    box(ax, 0.52, 0.52, 0.46, 0.42, "", C_ACCENT_L, C_ACCENT)
    ax.text(0.75, 0.905, "② 函数层重试 + 降级（RetryTemplate）", ha="center", va="center",
            fontsize=10.4, fontweight="bold", color=C_ACCENT)
    ax.text(0.545, 0.855,
            "· 在函数内部用 Spring Retry 实现\n"
            "· recoverer 即降级兜底\n"
            "· 实测：\n"
            "  17:27:30  第 1 次尝试 → 抛异常\n"
            "  17:27:31  第 2 次尝试 → 抛异常\n"
            "  17:27:32  第 3 次尝试 → 抛异常\n"
            "  17:27:32  [降级] 重试 3 次后仍然失败，已降级",
            ha="left", va="top", fontsize=7.8, color="#1a1a1a", linespacing=1.62)

    # 中间互斥标记
    box(ax, 0.455, 0.615, 0.09, 0.18, "互斥\n★\n异常被函数\ncatch 掉\nbinder 就\n感知不到",
        C_RED_L, C_RED, fs=7.4)

    # 版本事实
    box(ax, 0.02, 0.035, 0.96, 0.44, "", C_RED_L, C_RED)
    ax.text(0.045, 0.445, "★ 版本事实：4.x 已没有 fallbackConsumer 配置项",
            fontsize=10.4, fontweight="bold", color=C_RED)
    ax.text(0.045, 0.375,
            "· Spring Cloud Stream 4.1.6 与 Spring Cloud Function 4.1.6 都没有 fallbackConsumer 配置项 —— 它是 Stream 2.x 的遗产。\n"
            "· 证据：下载 spring-cloud-stream-4.1.6-sources.jar，全局搜索 fallback 关键字，\n"
            "  整个 org.springframework.cloud.stream 包只有 DefaultBinderFactory 里一处无关命中（bootstrap 注释）；\n"
            "  FunctionProperties$FunctionConfigurationProperties 也没有 fallback 字段。\n"
            "· 4.x 正确的降级方式：① 函数内 try-catch  ② 接入 Spring Integration 的 errorChannel 用 @ServiceActivator 处理\n"
            "· 更地道的生产实践：让异常逃逸 → binder 重试耗尽 → 消息进 DLQ → 由 DLQ 消费者做补偿或人工干预",
            ha="left", va="top", fontsize=8.0, color="#333333", linespacing=1.72)

    save(fig, "05-error-handling.png")


# ============================================================
# 图 6：配置速查
# ============================================================
def fig6():
    fig, ax = new_ax(12.4, 8.4)
    ax.text(0.5, 0.977, "Spring Cloud Stream 4.x 配置速查",
            ha="center", va="center", fontsize=15, fontweight="bold", color=C_MAIN)

    # 左：核心配置
    box(ax, 0.02, 0.30, 0.47, 0.645, "", C_MAIN_L, C_MAIN)
    ax.text(0.255, 0.908, "核心配置（最小可用集）", ha="center", va="center",
            fontsize=10.6, fontweight="bold", color=C_MAIN)

    ax.text(0.045, 0.872,
            "spring:\n"
            "  cloud:\n"
            "    function:\n"
            "      # ① 必须显式声明；分隔符是分号\n"
            "      definition: order;audit\n"
            "    stream:\n"
            "      function:\n"
            "        # ② 键含「函数名-out-」，值为 binding 名\n"
            "        bindings:\n"
            "          order-out-0: orderOut\n"
            "      bindings:\n"
            "        # ③ destination / group / content-type\n"
            "        orderOut:\n"
            "          destination: demo.order\n"
            "          content-type: application/json\n"
            "          group: order-group",
            ha="left", va="top", fontsize=7.4, color="#1a1a1a", linespacing=1.52)

    # 右：Binder 专属
    box(ax, 0.51, 0.545, 0.47, 0.40, "", C_GREEN_L, C_GREEN)
    ax.text(0.745, 0.908, "Rabbit Binder 专属配置", ha="center", va="center",
            fontsize=10.6, fontweight="bold", color=C_GREEN)
    ax.text(0.535, 0.868,
            "spring:\n"
            "  cloud:\n"
            "    stream:\n"
            "      rabbit:\n"
            "        # ★ 路径没有 .binder 这一层！\n"
            "        bindings:\n"
            "          orderOut:\n"
            "            producer:\n"
            "              routingKey: demo.order.key\n"
            "            consumer:\n"
            "              bindingRoutingKey: demo.order.key",
            ha="left", va="top", fontsize=7.4, color="#1a1a1a", linespacing=1.55)

    # 右下：常用属性
    box(ax, 0.51, 0.30, 0.47, 0.225, "", C_ACCENT_L, C_ACCENT)
    ax.text(0.745, 0.492, "常用属性速查", ha="center", va="center",
            fontsize=10.6, fontweight="bold", color=C_ACCENT)
    ax.text(0.535, 0.455,
            "destination          目的（exchange / topic）\n"
            "group                消费者组；相同则竞争消费\n"
            "content-type         内容类型（application/json / text/plain）\n"
            "consumer.max-attempts     重试次数（binder 层）\n"
            "consumer.back-off.*       重试间隔与退避策略\n"
            "producer.partition-count  分区数\n"
            "producer.partition-key-expression  分区键表达式",
            ha="left", va="top", fontsize=7.6, color="#1a1a1a", linespacing=1.68)

    # 底部：可观测性
    box(ax, 0.02, 0.035, 0.96, 0.245, "", "#fbfbfb", C_GRAY)
    ax.text(0.045, 0.252, "可观测性：actuator 端点（需显式暴露，否则 404）",
            fontsize=10, fontweight="bold", color=C_GRAY)
    ax.text(0.045, 0.145,
            "management:\n"
            "  endpoints:\n"
            "    web:\n"
            "      exposure:\n"
            "        include: health,info,env,beans,metrics,bindings,channels   # ★ bindings / channels 必须显式列出\n"
            "  # /actuator/bindings 能看到每个绑定的 bindingName、group、destination、扩展属性 —— 排查绑定问题的第一入口",
            ha="left", va="top", fontsize=7.8, color="#1a1a1a", linespacing=1.6)

    save(fig, "06-config-cheatsheet.png")


if __name__ == "__main__":
    fig1()
    fig2()
    fig3()
    fig4()
    fig5()
    fig6()
    print("ALL DONE")
