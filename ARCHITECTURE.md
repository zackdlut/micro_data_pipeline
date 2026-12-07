# 架构设计

## 1. 微内核与插件契约

内核（`kernel/`）只认识 `Record`（`dict` 加 `trace_id`、`ingested_at`、`source` 元数据）和三个基类。它不 import 任何插件、网络库或格式库，这一点由架构测试保证。内置插件与外部插件由同一个目录加载器发现，没有特权。

**基数统一**：内核把 `emit` 交给插件，插件 `await emit()` 0..N 次。filter emit 0 或 1 次，field-mapper 1 次，explode N 次。N→1 的聚合器在 `process` 中只更新状态，在 `on_tick`（时间窗口）或 `flush`（流结束）中 emit。Source 是被内核拉取的异步生成器，Sink 只有 `write`。所有基数转换都归结为"何时调用 emit"，内核无需区分插件种类。

## 2. 并发模型与背压

```mermaid
flowchart LR
  SRC[Source pump] -->|"Queue 128"| P1[Processor 1]
  P1 -->|"Queue 128"| PK[Processor k]
  PK -->|"Queue 128"| SNK[Sink]
  SRC -.->|"ctx.dead_letter"| DLQ[Dead-letter sink]
  P1 -.->|exception| DLQ
  SNK -.->|exception| DLQ
```

引擎运行在单线程 asyncio 上，每个阶段一个 Task，阶段之间是有界队列（`queue_size`）。插件方法不会被并发调用，无需加锁，记录保持 FIFO。

背压链：Sink 变慢导致队列写满，上游的 `await emit` 挂起并停止消费，最终 Source 的 `anext()` 不再被调用：文件不再读，HTTP 不再翻页，WebSocket 不再 receive，进而 TCP 窗口收缩。在途记录不超过队列容量之和加每阶段 1 条，与数据总量无关，因此 100 万条记录的 RSS 稳定在约 40 MB。协作式调度会让队列在满与空之间批量切换，减少上下文切换。

## 3. 生命周期与优雅停机

```mermaid
sequenceDiagram
  participant K as Kernel
  participant S as Source
  participant P as Processors
  participant O as Sink
  participant D as DLQ
  K->>S: EOF / SIGTERM: stop pulling, teardown
  K->>P: EOS queued behind in-flight records
  P->>P: flush(emit), teardown, forward EOS
  P->>O: residual records, then EOS
  O->>O: flush, close handles
  K->>D: EOS last, then exit 0
```

校验阶段一次性汇总所有拓扑和参数错误，然后以退出码 2 结束。`setup` 按 DLQ、Sink、Processors（倒序）、Source 的顺序执行，保证下游先就绪；任一步失败，就对已初始化的插件逆序 `teardown`。

停机由数据驱动。EOF 或首个信号到来后，内核停止拉取 Source。只有当 pump 阻塞在 Source 内部的 await 上时才取消它，已产出的记录不会被丢弃。随后 EOS 标记排在所有在途记录之后。每个阶段收到 EOS 时，前面的数据必然已处理完，于是依次 flush、teardown、转发 EOS。最后关闭 DLQ，退出码 0。第二次信号会强制退出，退出码 130。

## 4. 死信隔离边界

内核用 `try/except` 包住每一次 `process`、`write`、`on_tick`、`flush` 调用（IoC）。异常连同原始输入记录、插件 ID 与实例名、阶段、时间戳和 trace_id 被封装成信封，送入独立的 DLQ 队列，下一条记录照常流转。Source 通过 `ctx.dead_letter` 上报无法成为记录的原始数据。`FatalPluginError` 是唯一会触发停机的异常，排空后退出码 1。DLQ Sink 本身失败时，信封降级写到 stderr，进程绝不崩溃。

## 5. 开源组件选型

- **asyncio**（标准库）：协作式并发适合 IO 密集的流水线，有界 Queue 本身就是背压原语。
- **pydantic v2**：插件参数校验，提供精确的错误路径、禁止未知键，并生成 JSON Schema 供 `plugins describe` 使用。
- **PyYAML / json / tomllib**：只在 CLI 层解析配置，内核只接收 dict。
- **aiohttp**：一个库同时提供 HTTP 与 WebSocket 客户端，只在 `setup()` 中延迟导入。
- **argparse**：零依赖，常驻内存小。

未选用 Beam、Faust 等框架：它们过重，还会把调度和领域概念带进内核。
