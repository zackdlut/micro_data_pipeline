# pipeline-cli：微内核流式数据流水线引擎

`pipeline-cli` 是一个由命令行驱动的数据流水线引擎，采用微内核架构。内核只负责调度、背压、生命周期、故障隔离和死信路由，**不认识任何数据格式、网络协议或业务规则**。数据接入（Source）、转换（Processor）和输出（Sink）全部是插件，内置插件与用户自定义插件走同一套契约、同一套目录规范和同一个加载器。

```
Source ──▶ Processor₁ ──▶ … ──▶ Processorₖ ──▶ Sink
   └──────────┴─── 异常/毒丸记录 ───┴──────────▶ Dead-Letter Sink
```

- **真流式、有界内存**：Source 被惰性拉取，各级之间是有界队列。慢 Sink 会把背压一路传到 Source，1,000,000 条记录的 RSS 稳定在约 40 MB，可在 `--memory=128m` 下运行。
- **显式生命周期**：Validate（快速失败，一次性汇总所有错误）→ Init → Stream → Flush → Teardown。遇到 EOF 或 SIGINT/SIGTERM 时按严格顺序优雅停机，有状态插件的残余半批次 100% 吐出。
- **内核托管的错误边界**：任何单条记录的异常都不会让进程崩溃。原始记录、插件名、错误详情和时间戳会被封装成信封，送进死信 Sink。
- **插件脚手架**：`pipeline-cli new-plugin` 生成即可运行的插件骨架，11 个内置插件全部由它生成后填充逻辑（自举一致）。

文档导航：

- 本文：安装、运行、CLI 与配置参考、内置插件参数
- [PLUGIN_GUIDE.md](PLUGIN_GUIDE.md)：自定义插件开发指南，以 `regex-router` 为完整示例
- [ARCHITECTURE.md](ARCHITECTURE.md)：架构设计（插件契约、并发与背压、停机与死信）

---

## 1. 安装

要求：Linux 或 macOS，Python **3.11 及以上**。

**方式 A：uv（推荐，一键初始化）**

```bash
uv sync                          # 创建 .venv，安装运行依赖和开发依赖（pytest 等）
uv run pipeline-cli --help
# 或者激活虚拟环境后直接使用 pipeline-cli
source .venv/bin/activate
```

**方式 B：pip**

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"          # 不需要跑测试时可用 pip install -e .
pipeline-cli --help
```

**方式 C：Docker**

```bash
docker build -t pipeline-cli .
docker run --rm pipeline-cli run --config examples/quickstart.yaml
```

`python -m pipeline_engine` 与 `pipeline-cli` 等价。常用 Make 目标：`make setup`（uv sync）、`make test`、`make test-all`（含 1M 内存测试）、`make demo`、`make memtest`（Docker 128MB 测试）。

运行时依赖只有三个：`pydantic`（插件参数校验）、`PyYAML`（YAML 配置）、`aiohttp`（HTTP/WebSocket 插件）。选型理由见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 2. 快速开始

以下命令都在仓库根目录执行：

```bash
pipeline-cli run --config examples/quickstart.yaml
```

这条流水线从 `examples/data/sample.jsonl` 读取订单，依次经过 `field-mapper`（改名、转换类型、删除字段）、`filter`（`status == "paid" and amount >= 10`）、`explode`（每个商品拆成一条），最后输出到 stdout：

```json
{"order_id": 1, "status": "paid", "amount": 129.9, "customer_name": "Alice", "country": "CN", "item": {"sku": "A1", "qty": 1}, "item_index": 0}
...（共 7 条）
```

样例文件里故意混入了 4 条毒丸：截断的 JSON、JSON 数组、`amount: "N/A"` 和 `items` 不是列表。它们被分别路由到 `out/quickstart.dlq.jsonl`，进程仍以退出码 0 结束。stderr 的最后一行是运行汇总：

```
{"event": "summary", "exit_code": 0, "reason": "eof", "duration_s": 0.007, "peak_rss_mb": 39.7, "dead_letters": 4,
 "stages": {"jsonl-source": {"in": 0, "out": 9, "dead_lettered": 2}, "normalize": {"in": 9, "out": 8, "dead_lettered": 1}, ...}}
```

同一条流水线也有 JSON 和 TOML 版本：`examples/quickstart.json`、`examples/quickstart.toml`。

不写配置文件，纯命令行也能组装流水线：

```bash
pipeline-cli run \
  --source synthetic-source -p count=20 -p seed=1 \
  --processor filter -p 'expr=status == "active" and amount > 100' \
  --processor field-mapper -p drop=[tags] \
  --sink stdout-sink
```

更多示例见 [examples/](examples/)：

| 文件 | 演示内容 |
|------|----------|
| `quickstart.yaml/.json/.toml` | 三种配置格式、毒丸隔离 |
| `stress-1m.yaml` | 100 万条记录、有状态聚合、内存平稳 |
| `slow-sink.yaml` | 无界 Source + 自定义慢速 Sink，观察背压 |
| `aggregate-forever.yaml` | 无界流中途 SIGTERM，残余批次被冲刷 |
| `http-poll.yaml` / `ws-sub.yaml` | 对接 `tools/mock_server.py` 的 HTTP 轮询与 WebSocket 订阅（含故障注入） |
| `log-router.yaml` | 使用自定义插件 `regex-router`（见 PLUGIN_GUIDE） |

## 3. 核心概念

- **Record（数据记录）**：插件之间流转的是 `Record`，其中 `data` 是普通 `dict`，内核另外附带元数据 `trace_id`、`ingested_at`（摄入时间）和 `source`（来源插件实例名）。插件 emit 的派生记录会继承输入记录的 `trace_id`，所以能沿着整条流水线追踪一条数据。
- **插件实例名**：配置里的 `name:`，默认等于插件 ID。同一个插件出现多次时自动加后缀（如 `filter#0`、`filter#1`）。日志、汇总统计和死信里都使用实例名。
- **生命周期**：校验配置 → `setup()`（顺序为 DLQ、Sink、Processors 倒序、Source）→ 流式运行 → `flush()` → `teardown()`。任何一步配置或初始化失败，都会在数据流入之前以退出码 2 结束。

## 4. CLI 参考

```
pipeline-cli run         运行流水线
pipeline-cli validate    只做静态校验（解析插件、检查拓扑、校验全部参数），不运行
pipeline-cli new-plugin  生成插件骨架（别名 scaffold）
pipeline-cli plugins list | describe <ID> | check <DIR>...
```

每个命令都支持 `--help`，帮助末尾附有示例。

### 4.1 `run` / `validate`

| 选项 | 说明 |
|------|------|
| `-c, --config FILE` | 配置文件，按扩展名识别 `.yaml/.yml/.json/.toml` |
| `--format yaml\|json\|toml` | 强制指定配置格式 |
| `--source ID` / `--processor ID` / `--sink ID` / `--dead-letter ID` | 在命令行声明插件。`--processor` 可重复，顺序即执行顺序，并会**替换**配置文件里的 processors |
| `-p, --param KEY=VALUE` | 给**紧挨在前面**的那个插件传参数，可重复 |
| `--set PATH=VALUE` | 覆盖配置中任意位置的值，如 `--set source.params.count=100`、`--set 'processors[1].params.expr=amount > 1'` |
| `--plugin-dir DIR` | 额外的插件搜索路径，可重复 |
| `--queue-size N` | 各级队列容量，默认 128 |
| `--metrics-interval SEC` | 每 SEC 秒向 stderr 输出一次指标（队列深度、吞吐、RSS） |
| `--shutdown-timeout SEC` | 优雅停机超过 SEC 秒就强制退出（退出码 1），默认不限时 |
| `--log-level` | `debug` / `info` / `warning` / `error` |

值的解析规则：`-p` 和 `--set` 的值按 YAML 标量解析，`10` 是整数，`1.5` 是浮点数，`true` 是布尔，`null` 是空，`[a, b]` 是列表，`{a: 1}` 是映射，其余是字符串。嵌套键用点号，例如 `-p cast.amount=float`。

没有配置 `dead_letter` 时，死信默认写到 `./dead_letter.jsonl`。

### 4.2 `new-plugin`

```bash
pipeline-cli new-plugin --type processor --name regex-router --output ./plugins/
```

生成 `plugins/regex_router/{__init__.py, plugin.py, README.md, test_plugin.py}`，生成后不做任何修改就能运行，命令结束时会打印下一步操作。`--type` 取 `source|processor|sink`，`--name` 必须是 kebab-case。`--force` 覆盖已有目录，`--class-name` 指定类名。完整教程见 [PLUGIN_GUIDE.md](PLUGIN_GUIDE.md)。

### 4.3 `plugins`

```bash
pipeline-cli plugins list [--plugin-dir DIR] [--config FILE] [--json]   # 内置 + 自定义插件
pipeline-cli plugins describe filter [--json]                             # 参数、类型、默认值、示例、JSON Schema
pipeline-cli plugins check ./plugins/regex_router                         # 目录规范与契约检查
```

### 4.4 插件搜索路径

插件按以下顺序发现，同名 ID 冲突会快速失败，并打印两处定义的位置：

1. 内置插件目录 `src/pipeline_engine/plugins/`
2. 配置文件中的 `plugin_paths`（**相对配置文件所在目录**）
3. `--plugin-dir DIR`（相对当前目录）
4. 环境变量 `PIPELINE_PLUGIN_PATH`（多个路径用 `:` 分隔）
5. 已安装 Python 包声明的 entry point，组名为 `pipeline_engine.plugins`

搜索路径可以是单个插件目录（含 `plugin.py`），也可以是包含多个插件目录的父目录。

## 5. 配置文件参考

```yaml
version: 1                          # 可选，目前只有 1
plugin_paths: ["./plugins"]         # 可选，自定义插件目录，相对本文件
engine:                             # 可选
  queue_size: 128                   # 每个阶段间队列的容量（背压窗口）
  metrics_interval: 0               # >0 时周期输出指标到 stderr
  shutdown_timeout: null            # 优雅停机最长时间（秒），null 表示不限
  log_level: info
source:
  plugin: jsonl-source              # 插件 ID
  name: orders                      # 可选，实例名
  params: { path: ./in.jsonl }      # 插件参数（每个插件都会严格校验，未知键直接报错）
processors:                         # 可选，按顺序执行
  - plugin: field-mapper
    params: { cast: { amount: float } }
  - plugin: filter
    params: { expr: 'status == "active" and amount > 100' }
sink:
  plugin: file-sink
  params: { path: ./out.jsonl }
dead_letter:                        # 可选，默认 dead-letter-sink -> ./dead_letter.jsonl
  plugin: dead-letter-sink          # 任何 Sink 都可以挂在这里，例如 stdout-sink
  params: { path: ./dlq.jsonl }
```

- 数据文件路径（如 `path:`）相对**当前工作目录**；`plugin_paths` 相对**配置文件**。
- 校验是一次性汇总的，例如：

```
error: Invalid pipeline configuration (3 errors):
  - source.plugin: unknown plugin 'jsonl-sourse' (did you mean 'jsonl-source'?)
  - processors[0] (filter).params.expr: invalid expression: ...
  - sink (file-sink).params.path: required key is missing
```

## 6. 内置插件

| 类别 | ID | 基数 | 职责 |
|------|----|------|------|
| Source | `jsonl-source` | 0 → 1 惰性流 | 从文件或 stdin 逐行读 JSONL，畸形行进死信，不中断读取 |
| Source | `synthetic-source` | 0 → 1 生成 | 生成 N 条或无限条带时间戳、嵌套字段的合成数据 |
| Source | `http-poll-source` | 0 → N 轮询 | 周期 GET，拆包数组，跨周期保持游标，429/5xx/超时指数退避 |
| Source | `ws-sub-source` | 0 → 1 实时 | 订阅 ws:// 主题，闪断自动重连并重新订阅，响应停机信号 |
| Processor | `field-mapper` | 1 → 1 | 改名、删除、类型转换，转换失败进死信 |
| Processor | `filter` | 1 → 0/1 | 安全表达式过滤（不使用 eval） |
| Processor | `explode` | 1 → N | 把列表字段展开成 N 条，保留父级其余字段 |
| Processor | `batch-aggregator` | N → 1 | 满 K 条或超时发射统计，停机时 flush 残余批次 |
| Sink | `stdout-sink` | 1 → 0 | JSON Lines 输出到 stdout |
| Sink | `file-sink` | 1 → 0 | 带缓冲写文件，停机时 flush、fsync、关闭 |
| Sink | `dead-letter-sink` | 1 → 0 | 结构化落盘死信信封 |

权威参数说明以 `pipeline-cli plugins describe <ID>` 为准。每个插件目录下的 `README.md` 也有参数表和示例。

### 6.1 jsonl-source

| 参数 | 默认 | 说明 |
|------|------|------|
| `path` | `"-"` | 文件路径；`-` 表示读 stdin |
| `encoding` | `utf-8` | 文本编码 |
| `max_line_bytes` | `1048576` | 超过此长度的行进死信，不缓冲（防止超长行撑爆内存） |
| `skip_blank_lines` | `true` | 跳过空行（false 时空行进死信） |

死信 `record` 为 `{path, line_number, raw}`。示例：`cat in.jsonl | pipeline-cli run --source jsonl-source --sink stdout-sink`。

### 6.2 synthetic-source

| 参数 | 默认 | 说明 |
|------|------|------|
| `count` | `1000` | 生成条数；`null` 表示无限（用 Ctrl+C / SIGTERM 停止） |
| `rate` | `null` | 每秒条数；`null` 表示下游能接收多快就多快 |
| `start_id` | `0` | 起始 id |
| `seed` | `null` | 随机种子，便于复现 |
| `poison_ratio` | `0.0` | 让 `amount` 类型非法的记录比例（混沌测试） |
| `payload_bytes` | `0` | 附加 `payload` 字符串的字节数（制造内存压力） |

记录形如 `{"id", "ts", "event", "status", "amount", "user": {"id", "tier", "geo": {"country"}}, "tags"}`。

### 6.3 http-poll-source

| 参数 | 默认 | 说明 |
|------|------|------|
| `url` | 必填 | GET 接口地址 |
| `interval_seconds` | `5.0` | 两个轮询周期之间的间隔 |
| `items_path` | `"items"` | 响应中数组的点路径；`null` 表示响应体本身就是数组 |
| `cursor_path` | `"next_cursor"` | 下一页游标的点路径；`null` 表示不分页 |
| `cursor_param` | `"cursor"` | 携带游标的查询参数名 |
| `has_more_path` | `null` | 可选的"还有下一页"布尔字段 |
| `initial_cursor` | `null` | 第一次请求使用的游标 |
| `params` / `headers` | `{}` | 固定查询参数 / 请求头 |
| `timeout_seconds` | `10.0` | 单次请求超时 |
| `max_retries` | `5` | 瞬态错误（429、5xx、连接错误、超时）的重试次数 |
| `backoff_initial` / `backoff_max` / `backoff_multiplier` | `0.5` / `30` / `2.0` | 指数退避参数；429 优先遵守 `Retry-After` |
| `jitter` | `0.2` | 每次延迟的随机抖动比例 |
| `max_pages_per_poll` | `1000` | 单个周期最多翻页数 |
| `max_response_bytes` | `8388608` | 超过此大小的响应被拒绝（内存保护） |
| `dedupe_key` / `dedupe_window` | `null` / `10000` | 按字段去重（有界 LRU） |
| `max_polls` | `null` | 轮询 N 个周期后结束（有界模式） |

一个周期内连续翻页，直到游标为空或不再前进。只有当一页的所有条目都被下游接收后，游标才会推进，因此停机时不会跳过数据。重试耗尽或遇到其他 4xx 时，写日志和死信，等待下个周期再试。响应体不是 JSON、或数组里有非对象元素时，进死信。

### 6.4 ws-sub-source

| 参数 | 默认 | 说明 |
|------|------|------|
| `url` | 必填 | `ws://` 或 `wss://` 地址 |
| `topic` | `null` | 简写：连接后发送 `{"action": "subscribe", "topic": <topic>}` |
| `subscribe_message` | `null` | 每次（重）连接后发送的订阅消息（对象、列表或字符串），优先于 `topic` |
| `headers` | `{}` | 握手请求头 |
| `reconnect` / `max_reconnects` | `true` / `null` | 断线重连；连续失败 N 次后放弃（null 表示永不放弃） |
| `backoff_initial` / `backoff_max` / `backoff_multiplier` / `jitter` | `0.5` / `30` / `2.0` / `0.2` | 重连退避 |
| `heartbeat_seconds` | `20.0` | ping 间隔，用于发现死连接 |
| `connect_timeout` / `close_timeout` | `10` / `2` | 握手超时 / 关闭握手最长等待时间 |
| `max_message_bytes` | `4194304` | 超大帧会断开连接 |
| `unwrap_arrays` | `true` | JSON 数组消息拆成每个元素一条记录 |
| `max_messages` | `null` | 收到 N 条后结束（有界模式） |

非 JSON 帧进死信。下游变慢时 Source 不再调用 `receive()`，aiohttp 读缓冲满后暂停 socket 读取，背压最终传导到 TCP 窗口。

### 6.5 field-mapper

| 参数 | 默认 | 说明 |
|------|------|------|
| `rename` | `{}` | `旧路径: 新路径`，支持点路径，如 `{"user.name": customer}` |
| `cast` | `{}` | `路径: int\|float\|str\|bool` |
| `drop` | `[]` | 要删除的路径列表 |
| `int_strategy` | `strict` | 非整数转 int：`strict` 拒绝（`"42.5"` 转 int 失败），`truncate` 截断，`round` 四舍五入 |
| `on_missing` | `ignore` | 要改名或转换的字段不存在时：`ignore` 或 `error`（进死信） |
| `on_null` | `keep` | 要转换的字段为 null 时：`keep` 或 `error` |

执行顺序固定为 rename → cast → drop，至少要配置其中一项。bool 转换接受 `true/false/1/0/yes/no/on/off`。

### 6.6 filter

| 参数 | 默认 | 说明 |
|------|------|------|
| `expr` | 必填 | 条件表达式，启动时编译，语法错误直接快速失败 |
| `negate` | `false` | 保留**不**满足条件的记录 |

表达式语言：

- 字段：`amount`、`user.geo.country`、`tags[0]`、`user["tier"]`；键名不是合法标识符时用 `field("odd-key")`。缺失字段视为 `null`。
- 字面量：数字、`"字符串"`、`true/false/null`、列表 `["a", "b"]`。
- 运算：`== != < <= > >=`、`in`、`not in`、`is null`、`is not null`、`and/or/not`、`+ - * / // %`、`a if cond else b`。
- 函数：`len lower upper strip str int float abs round min max startswith endswith exists matches coalesce`。

`null` 参与大小比较时结果为 false。类型不兼容的比较（如字符串和数字比大小）不会静默丢弃，而是进死信，让数据质量问题可见。示例：`status == "active" and amount > 100`、`user.tier in ["gold", "silver"] and not exists("deleted_at")`、`matches(email, "@example\\.com$")`。

### 6.7 explode

| 参数 | 默认 | 说明 |
|------|------|------|
| `field` | 必填 | 列表字段的点路径 |
| `as` | `null` | 每个元素放进这个顶层字段并移除原列表；默认原位替换 |
| `index_field` | `null` | 同时写入元素下标 |
| `keep_empty` | `false` | 空列表时仍输出一条（元素为 null）；默认不输出 |
| `on_non_list` | `error` | 字段缺失或不是列表：`error` 进死信，`passthrough` 原样放行，`drop` 丢弃 |

`{"user": "alice", "tags": ["a", "b"]}` 配合 `{field: tags, as: tag}` 会输出 `{"user": "alice", "tag": "a"}` 和 `{"user": "alice", "tag": "b"}`。

### 6.8 batch-aggregator

| 参数 | 默认 | 说明 |
|------|------|------|
| `batch_size` | `100` | 每 K 条发射一次汇总 |
| `window_seconds` | `null` | 当前批次最早的记录超过此时长也发射（持续高负载下照样准时触发） |
| `fields` | `[]` | 要统计的数值字段（点路径） |
| `skip_invalid` | `false` | 非数值时忽略该值；默认整条记录进死信，且不污染当前批次 |

输出：`{"batch_id", "count", "trigger": "size"|"timeout"|"flush", "window_start", "window_end", "stats": {字段: {count, sum, min, max, avg}}}`。只保存 O(1) 的统计量，不缓存原始记录。EOF 或 SIGINT/SIGTERM 时，`flush()` 输出未满的残余批次（`trigger: "flush"`）。

### 6.9 stdout-sink

| 参数 | 默认 | 说明 |
|------|------|------|
| `pretty` | `false` | 缩进输出（多行，不再是严格的 JSON Lines） |
| `include_meta` | `false` | 附加 `_meta`（trace_id、ingested_at、source） |
| `ensure_ascii` | `false` | 转义非 ASCII 字符 |
| `flush_interval` | `0.2` | 输出在缓冲区停留的最长秒数（0 表示逐行刷新） |

下游管道关闭（如 `| head`）时触发 `FatalPluginError`，流水线优雅停机，退出码 1。

### 6.10 file-sink

| 参数 | 默认 | 说明 |
|------|------|------|
| `path` | 必填 | 输出文件（JSON Lines） |
| `mode` | `overwrite` | `overwrite` 或 `append` |
| `buffer_size` | `65536` | 写缓冲字节数（0 表示不缓冲） |
| `flush_interval` | `1.0` | 至少每隔多少秒把缓冲推给操作系统（null 表示只在满时） |
| `fsync_on_close` | `true` | 关闭前 fsync |
| `include_meta` / `ensure_ascii` | `false` / `false` | 同 stdout-sink |
| `create_dirs` | `true` | 自动创建父目录 |

### 6.11 dead-letter-sink

| 参数 | 默认 | 说明 |
|------|------|------|
| `path` | `dead_letter.jsonl` | 死信文件 |
| `mode` | `overwrite` | `overwrite` 或 `append` |
| `include_traceback` | `false` | 保留非预期异常的 Python traceback |
| `fsync_on_close` / `create_dirs` | `true` / `true` | 同 file-sink |

结束时在日志里输出死信总数。

## 7. 死信信封

信封由内核统一构造，插件无需关心。每行一个 JSON 对象：

```json
{
  "timestamp": "2026-12-07T06:42:21.185Z",
  "plugin": "field-mapper",
  "plugin_name": "normalize",
  "stage": "processors[0]",
  "error": {"type": "RecordError", "message": "cast: field 'amount' value 'N/A' cannot be converted to float: ..."},
  "record": {"order_id": 6, "status": "paid", "amount": "N/A", "...": "原始输入记录，未被修改"},
  "meta": {"trace_id": "20015554d-5", "ingested_at": "2026-12-07T06:42:21.185Z", "source": "jsonl-source"}
}
```

- `plugin` 是插件 ID，`plugin_name` 是实例名，`stage` 是它在流水线中的位置（`source`、`processors[i]`、`sink`）。
- Source 上报的坏数据（例如无法解析的行）没有对应的 Record，此时 `record` 是插件提供的原始载荷，`meta` 为 null。
- 非 `RecordError` 的意外异常会附带 `error.traceback`（`dead-letter-sink` 默认不落盘，可用 `include_traceback: true` 打开）。
- 如果死信 Sink 本身写入失败，信封会改写到 stderr（带 `fallback_reason`），进程仍然不会崩溃。

## 8. 信号、停机与退出码

收到 EOF，或第一次收到 SIGINT/SIGTERM 时，按以下顺序优雅停机：

1. 立即停止拉取 Source（正阻塞在网络读取或 sleep 上的 Source 会被唤醒），然后调用它的 `teardown()`；
2. 一个 EOS 标记排在所有在途记录之后流经整条流水线；
3. 每个 Processor 处理完前面的全部记录后，依次调用 `flush()`（吐出残余半批次）和 `teardown()`；
4. 主 Sink 写完全部记录后执行 `flush()` 和 `teardown()`（文件 flush、fsync、close）；
5. 最后关闭死信 Sink。

| 退出码 | 含义 |
|--------|------|
| 0 | 正常结束：EOF，或信号触发的优雅停机完成 |
| 1 | 运行期致命错误，例如 Source 连接彻底失败或 Sink 不可写（仍会先排空并 flush） |
| 2 | 配置无效或启动失败（此时还没有任何数据流动） |
| 130 | 优雅停机过程中再次收到信号，强制退出 |

`engine.shutdown_timeout` 可以限制排空时长。

## 9. 可观测性

所有日志都写到 stderr，stdout 只用于数据输出。设置 `--metrics-interval 2` 后每 2 秒输出一行：

```json
{"event": "metrics", "uptime_s": 4.0, "rss_mb": 40.0, "source_rate": 181.8, "sink_rate": 181.8,
 "queue_depths": [128, 128], "queue_capacity": 128, "dead_letters": 0, "stages": {...}}
```

`queue_depths` 长期顶满、`source_rate ≈ sink_rate` 就说明背压生效：Sink 是瓶颈，Source 被限速。结束时输出 `summary` 行，内容包括每个实例的 in/out/dead_lettered 计数、峰值 RSS、停机原因和退出码。

## 10. 测试与验证

```bash
uv run pytest                 # 默认套件（约 30 秒）：内核、CLI、e2e 混沌测试、全部插件自带测试
uv run pytest -m slow         # 100 万条记录的 RSS 测试
uv run pytest -m ""           # 全部
```

测试套件覆盖：

- **内核**：三种配置格式等价、快速失败与汇总报错、插件 ID 冲突、FIFO 顺序、0..N/N→1 基数、随机异常毒丸隔离与信封格式、背压上界（在途记录数不超过队列总容量加常数）、生命周期调用顺序探针、setup 失败时逆序 teardown、二次信号与停机超时、架构纯度（内核不 import 插件/aiohttp/yaml）、自举一致性（每个内置插件与新生成的脚手架通过同一个检查）。
- **e2e（子进程运行真实 CLI）**：quickstart 三种格式；随机畸形 JSON、非对象和类型错误混合文件，死信数精确等于注入数；HTTP 随机 429/503 加垃圾响应，所有条目恰好拉取一次；WebSocket 每 40 条闪断一次，无缺口无重复；无限流中途 SIGTERM/SIGINT，所有批次 count 之和等于 max_id+1，且最后一批 trigger 为 flush；慢 Sink 背压；盲盒开发者体验（scaffold → check → list → run → pytest）。
- **内存**（`-m slow`）：100 万条记录全程采样子进程 RSS，峰值约 40 MB，后半程无增长趋势。

**128 MB 硬限测试（Docker）**：

```bash
make memtest                  # = bash scripts/memtest.sh
```

脚本构建镜像，在 `--memory=128m --memory-swap=128m` 的容器里运行三个场景，并打印 cgroup 的 `memory.peak`：

1. 100 万条约 1 KB 的记录（总量约 1 GB）流经 field-mapper、filter、batch-aggregator 写文件；
2. 100 万条记录接人为慢速 Sink（`examples/plugins/slow_sink`），背压把摄入速率压到 Sink 速率；
3. 无界 Source 接 5 ms/条的慢速 Sink，运行 10 秒后发送 SIGTERM，排空后退出码为 0。

OOM 会表现为退出码 137，脚本据此判定失败。

参考结果（WSL2，Docker 29，python:3.12-slim）：

| 场景 | 耗时 | 进程 RSS | cgroup 峰值 | 说明 |
|---|---|---|---|---|
| 1. 1M × 1 KB 聚合写文件 | 18 s | 39.6 MB | 27 MB | 667 个批次，1054 条毒丸进入死信 |
| 2. 1M 条进慢速 Sink | 122 s | 39.5 MB | 25 MB | source_rate 与 sink_rate 一致（约 8.1k/s），队列持续满 128 |
| 3. 慢速 Sink 中途 SIGTERM | 10.7 s | 39.3 MB | 26 MB | 两个队列都满，排空后退出码 0 |

如果构建机位于 TLS 拦截代理之后，容器里的 `pip install` 可能报 `CERTIFICATE_VERIFY_FAILED`。可以在别处构建镜像（或用宿主机下载的 wheel 离线构建），再复用它：

```bash
SKIP_BUILD=1 IMAGE=<镜像名> bash scripts/memtest.sh
```

也可以手动执行：

```bash
docker run --rm --memory=128m --memory-swap=128m pipeline-cli \
  run --config examples/stress-1m.yaml --metrics-interval 2
# 100 万条记录接人为慢速 Sink（每 50 条 sleep 5 ms，约 2 分钟），观察 source_rate 被压到 sink_rate
docker run --rm --memory=128m --memory-swap=128m pipeline-cli \
  run --source synthetic-source -p count=1000000 --plugin-dir examples/plugins \
      --sink slow-sink -p delay_ms=5 -p every=50 --metrics-interval 5
```

**混沌演示**（mock 服务可注入 429/503、畸形响应、游标分页、WS 闪断和非 JSON 帧）：

```bash
python tools/mock_server.py --port 8080 --items 200 --fail-rate 0.3 --malformed-rate 0.05 \
    --ws-drop-every 50 --ws-malformed-rate 0.02 &
pipeline-cli run --config examples/http-poll.yaml      # Ctrl+C 结束
pipeline-cli run --config examples/ws-sub.yaml         # Ctrl+C 结束，残余窗口被 flush

pipeline-cli run --config examples/aggregate-forever.yaml & sleep 3; kill -TERM $!; wait $!; echo "exit=$?"
```

## 11. 仓库结构

```
src/pipeline_engine/
  sdk.py             插件唯一需要 import 的公开 API
  testing.py         插件测试夹具 run_source / run_processor / run_sink
  kernel/            微内核：记录、契约、配置模型、注册表、运行时、死信、指标
  cli/               argparse 入口、配置文件加载、脚手架模板
  plugins/           11 个内置插件，每个目录：__init__.py plugin.py README.md test_plugin.py
examples/            示例配置、样例数据、自定义插件（regex_router、slow_sink）
tools/mock_server.py 带故障注入的 HTTP/WS mock 服务
scripts/memtest.sh   Docker 128MB 内存测试
tests/               kernel / cli / e2e 测试
```
