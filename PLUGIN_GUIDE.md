# 自定义插件开发指南

本指南演示外部开发者如何**不阅读、不修改内核源码**，只靠 CLI 脚手架和本文，创建、注册、运行并测试一个新插件。完整示例是 `regex-router`：一个 Processor，用正则表达式给记录打路由标签。最终代码就在 [examples/plugins/regex_router/](examples/plugins/regex_router/)。

前提：已按 [README.md](README.md#1-安装) 完成安装，`pipeline-cli --help` 能正常输出。插件代码只需要 import `pipeline_engine.sdk`，测试代码再加上 `pipeline_engine.testing`。

## 0. 一分钟速览

```bash
pipeline-cli new-plugin --type processor --name regex-router --output ./plugins/   # 生成
pipeline-cli plugins check ./plugins/regex_router                                  # 检查契约
pipeline-cli plugins list --plugin-dir ./plugins                                   # 确认已注册
pipeline-cli run --plugin-dir ./plugins \
    --source synthetic-source -p count=5 --processor regex-router --sink stdout-sink
python -m pytest plugins/regex_router                                              # 跑自带测试
```

上面每一步都能直接成功：生成的骨架无需修改即可运行（Processor 默认直通，Source 会生成示例记录，Sink 负责计数）。后面的章节逐步把它变成真正的 `regex-router`。

## 1. 生成骨架

```bash
$ pipeline-cli new-plugin --type processor --name regex-router --output ./plugins/
Created processor plugin 'regex-router' (class RegexRouter) in plugins/regex_router/
  plugins/regex_router/__init__.py
  plugins/regex_router/plugin.py   <- implement your logic here (search for TODO)
  plugins/regex_router/README.md
  plugins/regex_router/test_plugin.py

Next steps:
  1. Edit plugins/regex_router/plugin.py (Config fields + the lifecycle hooks marked TODO).
  2. Check the contract:   pipeline-cli plugins check plugins/regex_router
  ...
```

- `--type`：`source`、`processor` 或 `sink`。
- `--name`：插件 ID，必须是 kebab-case（小写字母和数字，用 `-` 连接），在所有插件中全局唯一。目录名是把 `-` 换成 `_` 后的结果。
- `--output`：父目录，默认 `./plugins`。另有 `--class-name`（自定义类名）和 `--force`（覆盖已有目录）。

生成的四个文件与 11 个内置插件的目录规范完全相同（内置插件本身就是这样生成的）：

| 文件 | 作用 |
|------|------|
| `__init__.py` | 包标记，导出插件类和配置类 |
| `plugin.py` | 配置模型和全部生命周期钩子，`TODO` 标出了要填写业务逻辑的位置 |
| `README.md` | 参数表与用法示例（`plugins check` 会检查其中是否提到插件 ID） |
| `test_plugin.py` | 基于 `pipeline_engine.testing` 的 pytest 测试 |

## 2. 读懂生成的 plugin.py

骨架的结构如下（省略了注释）：

```python
from pipeline_engine.sdk import Emit, Field, PluginConfig, Processor, Record, RecordError

class RegexRouterConfig(PluginConfig):          # 1. 参数模型：params: 下面的键
    tag_field: str | None = Field(default=None, description="...")

class RegexRouter(Processor):                    # 2. 基类决定插件类型
    """TODO: one-line description ..."""          #    第一行文档字符串显示在 plugins list 中
    plugin_id = "regex-router"                   # 3. 全局唯一 ID
    Config = RegexRouterConfig
    tick_interval: float | None = None           # 4. 需要定时回调时设置为秒数

    async def setup(self) -> None: ...           # 启动阶段：打开资源；抛异常则启动失败（退出码 2）
    async def process(self, record: Record, emit: Emit) -> None: ...   # 每条输入记录调用一次
    async def on_tick(self, emit: Emit) -> None: ...                   # 每 tick_interval 秒调用一次
    async def flush(self, emit: Emit) -> None: ...                     # 流结束（EOF 或信号）时调用一次
    async def teardown(self) -> None: ...        # 释放资源
```

生命周期由内核驱动，插件自己不要调用这些方法：

```
Config 校验 ──▶ setup() ──▶ process()* / on_tick()* ──▶ flush() ──▶ teardown()
```

- `self.config` 是校验后的配置对象（`RegexRouterConfig` 实例）。
- `self.ctx` 提供内核服务：`name`（实例名）、`stage`、`logger`、`stopping`、`await sleep(s)`、`await dead_letter(payload, error)`、`await run_blocking(fn, *args)`。

## 3. 实现业务逻辑

目标：读取记录中的一个文本字段，按顺序匹配一组正则，把第一个命中的路由名写进 `target` 字段。未命中的记录可以打默认标签、丢弃或送进死信。

### 3.1 声明参数

```python
import re
from typing import Literal

from pipeline_engine.sdk import (
    MISSING, CopyOnWrite, Emit, Field, PluginConfig, Processor, Record, RecordError,
    field_validator, get_path, split_path,
)


class RegexRouterConfig(PluginConfig):
    """Parameters accepted under ``params:`` for this plugin."""

    field: str = Field(description="Dotted path of the text field to match, e.g. message or http.path")
    routes: dict[str, str] = Field(
        min_length=1,
        description="Ordered map route-name -> regex; the first pattern that matches (re.search) wins",
    )
    target: str = Field(default="route", description="Dotted path that receives the route name")
    on_unmatched: Literal["default", "drop", "error"] = Field(
        default="default",
        description="No pattern matched: tag with default_route, drop the record, or dead-letter it",
    )
    default_route: str = Field(default="unmatched", description="Route name used when on_unmatched=default")
    ignore_case: bool = Field(default=False, description="Case-insensitive matching")
    groups_field: str | None = Field(
        default=None,
        description="When set, named groups (?P<name>...) of the match are stored here as an object",
    )

    @field_validator("routes")
    @classmethod
    def _patterns_compile(cls, routes: dict[str, str]) -> dict[str, str]:
        problems = []
        for name, pattern in routes.items():
            try:
                re.compile(pattern)
            except re.error as exc:
                problems.append(f"route {name!r}: invalid regex {pattern!r}: {exc}")
        if problems:
            raise ValueError("; ".join(problems))
        return routes
```

要点：

- `PluginConfig` 是 pydantic 模型，并且**禁止未知键**：用户拼错参数名会在启动前报错，并列出允许的键。
- 每个字段的类型、默认值和 `description` 都会出现在 `pipeline-cli plugins describe regex-router` 的输出中，这就是插件的参数文档。
- 校验器里抛出的 `ValueError` 会变成启动期错误（退出码 2），例如 `processors[0] (regex-router).params.routes: route 'bad': invalid regex ...`。能在启动时发现的问题，就不要拖到运行时。
- 参数名与 Python 关键字冲突时，可以用别名：`as_: str = Field(alias="as")`，并设置 `model_config = ConfigDict(populate_by_name=True)`。

### 3.2 实现钩子

```python
class RegexRouter(Processor):
    """Tag each record with the first route whose regex matches a text field."""

    plugin_id = "regex-router"
    Config = RegexRouterConfig
    config: RegexRouterConfig

    async def setup(self) -> None:
        cfg = self.config
        flags = re.IGNORECASE if cfg.ignore_case else 0
        self.routes = [(name, re.compile(pattern, flags)) for name, pattern in cfg.routes.items()]
        self.field = split_path(cfg.field)
        self.target = split_path(cfg.target)
        self.groups_field = split_path(cfg.groups_field) if cfg.groups_field else None
        self.counts: dict[str, int] = {}

    async def process(self, record: Record, emit: Emit) -> None:
        cfg = self.config
        value = get_path(record.data, self.field)
        if value is MISSING:
            raise RecordError(f"field {cfg.field!r} is missing")
        if not isinstance(value, str):
            raise RecordError(f"field {cfg.field!r} must be a string, got {type(value).__name__}")

        route, match = None, None
        for name, pattern in self.routes:
            match = pattern.search(value)
            if match:
                route = name
                break
        if route is None:
            if cfg.on_unmatched == "drop":
                return                                    # 不 emit 就是丢弃（1 -> 0）
            if cfg.on_unmatched == "error":
                raise RecordError(f"no route matched {cfg.field}={value[:200]!r}")
            route = cfg.default_route

        self.counts[route] = self.counts.get(route, 0) + 1
        out = CopyOnWrite(record.data)                    # 不要原地修改输入记录
        out.set(self.target, route)
        if self.groups_field is not None:
            out.set(self.groups_field, match.groupdict() if match else {})
        await emit(record.derive(out.data))               # 1 -> 1；派生记录继承 trace_id

    async def teardown(self) -> None:
        self.ctx.logger.info("regex-router routes: %s", self.counts)
```

不需要的钩子（这里是 `on_tick` 和 `flush`）可以直接删除，基类里已有空实现。

几个 SDK 小工具：

| 工具 | 用途 |
|------|------|
| `get_path(data, "a.b[0]")` | 读取点路径，缺失时返回 `MISSING`（也可传默认值） |
| `split_path("a.b")` | 预先拆分路径，热路径上更快 |
| `CopyOnWrite(data)` | 只复制被修改的那条路径上的字典，`.set/.pop/.get`，结果在 `.data` |
| `record.derive(new_data)` | 生成继承 trace_id 和来源的新记录 |

`emit` 可以接受普通 `dict`，内核会自动包装并继承当前输入记录的 trace_id。所以 `await emit({**record.data, "route": route})` 也可以，只是 `record.derive` 更直观。

## 4. 注册插件

内核没有硬编码任何插件导入，内置插件和你的插件走同一个目录加载器。注册就是告诉内核去哪里找，有四种方式：

**a) 配置文件 `plugin_paths`（推荐）**：路径相对**配置文件所在目录**。

```yaml
plugin_paths: ["./plugins"]
```

**b) 命令行 `--plugin-dir`**：路径相对当前目录，可重复。

```bash
pipeline-cli run --config pipeline.yaml --plugin-dir ./plugins
```

**c) 环境变量**：多个路径用 `:` 分隔。

```bash
export PIPELINE_PLUGIN_PATH=$PWD/plugins
```

**d) 作为 pip 包分发**：在你的包的 `pyproject.toml` 中声明 entry point，安装后自动可用。

```toml
[project.entry-points."pipeline_engine.plugins"]
regex-router = "my_package.regex_router.plugin:RegexRouter"
```

搜索路径可以指向单个插件目录，也可以指向包含多个插件目录的父目录。插件目录里可以放辅助模块并使用相对导入（如 `from .helpers import x`）。如果你的插件 ID 与已有插件重复，启动会失败，并打印两处定义的路径。

## 5. 验证

```bash
$ pipeline-cli plugins check ./plugins/regex_router
OK   ./plugins/regex_router

$ pipeline-cli plugins list --plugin-dir ./plugins
ID                TYPE       ORIGIN    DESCRIPTION
...
regex-router      processor  external  Tag each record with the first route whose regex matches a text field.

$ pipeline-cli plugins describe regex-router --plugin-dir ./plugins
regex-router (processor, external)
  Tag each record with the first route whose regex matches a text field.
  location: /path/to/plugins/regex_router

Parameters:
  field: string  (required)
      Dotted path of the text field to match, e.g. message or http.path
  routes: map[str, string]  (required)
  ...
```

`plugins check` 检查目录规范（四个文件齐全）和契约：ID 格式、`Config` 继承 `PluginConfig`、钩子都用 `async def` 声明、Source 的 `read` 是异步生成器、`process`/`write` 已实现、README 提到了插件 ID。

`validate` 用于在不运行的情况下检查一份配置：

```bash
$ pipeline-cli validate --plugin-dir ./plugins --source jsonl-source \
    --processor regex-router -p field=message -p 'routes={bad: "(unclosed"}' --sink stdout-sink
error: Invalid pipeline configuration: processors[0] (regex-router).params.routes: route 'bad': invalid regex '(unclosed': missing ), unterminated subpattern at position 0 (got {'bad': '(unclosed'})
$ echo $?
2
```

有多个错误时，会一次性逐条列出（`Invalid pipeline configuration (N errors):`）。

## 6. 运行

配置文件写法，见 [examples/log-router.yaml](examples/log-router.yaml)：

```yaml
plugin_paths: ["plugins"]                # 相对本文件
source:
  plugin: jsonl-source
  params: { path: examples/data/logs.jsonl }
processors:
  - plugin: regex-router
    params:
      field: message
      routes:
        alert: '^(ERROR|FATAL)\b'
        warn: '^WARN(ING)?\b'
        info: '^INFO\b'
      target: severity
      default_route: other
  - plugin: filter
    params: { expr: 'severity in ["alert", "warn"]' }
sink:
  plugin: stdout-sink
dead_letter:
  plugin: dead-letter-sink
  params: { path: out/log-router.dlq.jsonl }
```

```bash
$ pipeline-cli run --config examples/log-router.yaml
{"ts": "2026-12-07T08:00:02Z", "service": "api", "message": "WARN GET /search 200 1830ms slow query", "severity": "warn"}
{"ts": "2026-12-07T08:00:03Z", "service": "worker", "message": "ERROR job 981 failed: disk full", "severity": "alert"}
{"ts": "2026-12-07T08:00:06Z", "service": "api", "message": "FATAL out of memory in request handler", "severity": "alert"}
```

`message` 不是字符串和缺少 `message` 的两条记录进了死信，流水线照常结束，退出码 0。

纯命令行写法：

```bash
pipeline-cli run --plugin-dir examples/plugins \
  --source jsonl-source -p path=examples/data/logs.jsonl \
  --processor regex-router -p field=message -p 'routes={alert: "^(ERROR|FATAL)", warn: "^WARN"}' \
  --sink stdout-sink
```

## 7. 测试

`pipeline_engine.testing` 把你的插件放进**真实的内核运行时**（有界队列、死信边界、flush/teardown 顺序），前面接内存 Source，后面接内存 Sink：

```python
from pathlib import Path

import pytest

from pipeline_engine.testing import ConfigError, load_plugin, make_config, run_processor

Plugin = load_plugin(Path(__file__).parent)       # 与 CLI 相同的加载器

ROUTES = {"error": r"\b(ERROR|FATAL)\b", "warn": r"\bWARN(ING)?\b"}


def test_routes_and_default():
    result = run_processor(Plugin, {"field": "msg", "routes": ROUTES},
                           [{"msg": "ERROR disk full"}, {"msg": "hello"}])
    assert [r["route"] for r in result.outputs] == ["error", "unmatched"]


def test_bad_records_are_dead_lettered_not_fatal():
    result = run_processor(Plugin, {"field": "msg", "routes": ROUTES}, [{"msg": 42}, {"msg": "WARN x"}])
    assert result.exit_code == 0
    assert result.outputs == [{"msg": "WARN x", "route": "warn"}]
    assert result.dead_letters[0]["error"]["message"] == "field 'msg' must be a string, got int"


def test_invalid_regex_fails_at_validation_time():
    with pytest.raises(ConfigError, match="invalid regex"):
        make_config(Plugin, {"field": "msg", "routes": {"bad": "(unclosed"}})
```

```bash
python -m pytest plugins/regex_router -q
```

| 函数 | 说明 |
|------|------|
| `load_plugin(dir)` | 用内核加载器加载目录中的插件类 |
| `make_config(cls, params)` | 按 `run` 的规则校验参数，失败时抛 `ConfigError` |
| `run_processor(cls, params, records)` | 把 records（列表或异步可迭代对象）送入 Processor |
| `run_source(cls, params, limit=None, timeout=None)` | 收集 Source 的输出；无界 Source 用 `limit=` 或 `timeout=` 结束 |
| `run_sink(cls, params, records)` | 把记录写进 Sink，通过 `result.plugin` 检查副作用 |
| `arun_processor` / `arun_source` / `arun_sink` | 对应的 async 版本，用于 `async def` 测试 |

返回的 `PluginRunResult` 包含：`outputs`（到达 Sink 的记录数据列表）、`records`（带元数据的 Record）、`dead_letters`（死信信封列表）、`exit_code`、`plugin`（被测插件实例，可检查内部状态）。

## 8. 错误处理契约

微内核接管了错误边界，插件只需要按语义抛异常：

| 情况 | 做法 | 内核行为 |
|------|------|----------|
| 某条记录不合法（预期内的拒绝） | `raise RecordError("why")` | 原始输入记录进死信（不带 traceback），继续处理下一条 |
| 处理某条记录时出了 bug 或意外异常 | 什么都不用做 | 同样进死信，附带 traceback，流水线继续 |
| Source 读到无法变成记录的原始数据（如畸形行） | `await self.ctx.dead_letter(payload, "why")` | 载荷进死信，Source 继续读 |
| 插件已无法继续工作（如输出管道断开） | `raise FatalPluginError("why")` | 优雅停机（排空、flush），退出码 1；Sink 剩余的记录全部进死信 |
| 启动时资源不可用（连不上、文件不存在） | 在 `setup()` 中抛异常 | 启动失败，已初始化的插件被逆序 teardown，退出码 2，没有数据流入 |
| 参数不合法 | 用 pydantic 类型或校验器约束 | 启动前汇总报错，退出码 2 |
| Source 的 `read()` 抛出异常 | 瞬态错误应在插件内部重试（参考 http-poll-source） | 停止 Source，排空在途记录，退出码 1 |

另外两条规则：**不要原地修改 `record.data`**，用 `CopyOnWrite` 或新建 dict，这样死信里保存的才是原始输入。插件方法不会被并发调用，所以**不需要加锁**。

## 9. 有状态插件：flush 与 tick

N → 1 聚合类插件把状态保存在实例属性里，发射时机有三种：

```python
import time

from pipeline_engine.sdk import Processor


class CountPerMinute(Processor):
    """Count records per 60 s window."""

    plugin_id = "count-per-minute"
    tick_interval = 1.0                        # 每秒检查一次窗口（持续高负载下也会准时触发）

    async def setup(self) -> None:
        self.n, self.opened = 0, None

    async def process(self, record, emit) -> None:
        self.n += 1                            # 只保存 O(1) 的状态，不缓存原始记录
        self.opened = self.opened or time.monotonic()

    async def on_tick(self, emit) -> None:     # 按时间发射
        if self.opened and time.monotonic() - self.opened >= 60:
            await self._emit(emit, "timeout")

    async def flush(self, emit) -> None:       # EOF 或 SIGINT/SIGTERM：吐出残余半批次
        if self.n:
            await self._emit(emit, "flush")

    async def _emit(self, emit, trigger) -> None:
        await emit({"count": self.n, "trigger": trigger})
        self.n, self.opened = 0, None
```

- `flush(emit)` 在流结束时**恰好调用一次**。此时上游的所有记录都已经到达，flush 中 emit 的记录会正常流向下游，然后才轮到下游插件的 flush。无论正常结束还是收到停机信号，残余数据都不会丢失。
- `on_tick` 与 `process` 由同一个任务调用，不会并发执行。
- Sink 的 `flush()`（无参数）在最后一条记录写完后调用，用于把缓冲推到底层资源，然后才调用 `teardown()`。

## 10. 背压守则

背压是自动的，前提是插件遵守以下几条：

1. **永远 `await emit(...)`**。下游忙时 emit 会挂起，这正是背压。不要用 `create_task(emit(...))` 绕过它。
2. **不要无界缓存**。聚合时保存统计量而不是记录本身；确实需要缓冲时设置上限，满了就 emit 或写出。
3. **不要阻塞事件循环**。阻塞 IO 或重 CPU 计算用 `await self.ctx.run_blocking(fn, *args)`（在线程池中执行）；等待用 `await self.ctx.sleep(s)`，不要用 `time.sleep`。`ctx.sleep` 在停机时会提前返回 `True`。
4. **Source 要惰性生产**：在生成器里"读一条、yield 一条"，不要预先把全部数据读进列表。`yield` 返回时，上一条记录已经被内核队列接收；如果你在维护游标或偏移量，应在 `yield` 返回之后再推进它。

## 11. Source 与 Sink 示例

**Source**：逐行惰性读取 CSV，多余列的行进死信。

```python
import csv

from pipeline_engine.sdk import Field, PluginConfig, Source


class CsvSourceConfig(PluginConfig):
    path: str = Field(description="CSV file with a header row")
    delimiter: str = Field(default=",", min_length=1, max_length=1, description="Column separator")


class CsvSource(Source):
    """Read a CSV file lazily, one record per row."""

    plugin_id = "csv-source"
    Config = CsvSourceConfig
    config: CsvSourceConfig

    async def setup(self) -> None:
        self.fh = open(self.config.path, newline="", encoding="utf-8")   # 文件不存在 -> 启动失败

    async def read(self):                       # 必须是异步生成器（包含 yield）
        reader = csv.DictReader(self.fh, delimiter=self.config.delimiter)
        for row in reader:
            if None in row:                     # 比表头多出的列
                await self.ctx.dead_letter({"line": reader.line_num, "extra": row.pop(None)}, "too many columns")
                continue
            yield row                           # 下游忙时内核不再拉取，这里自然暂停

    async def teardown(self) -> None:
        self.fh.close()
```

**Sink**：写入 SQLite，阻塞调用放进线程池，按批提交，停机时提交残余批次。

```python
import json
import sqlite3

from pipeline_engine.sdk import Field, PluginConfig, Record, Sink


class SqliteSinkConfig(PluginConfig):
    path: str = Field(description="SQLite database file")
    table: str = Field(default="records", pattern=r"^[A-Za-z_][A-Za-z0-9_]*$", description="Table name")
    commit_every: int = Field(default=500, ge=1, description="Rows per transaction")


class SqliteSink(Sink):
    """Store every record as a JSON row in SQLite."""

    plugin_id = "sqlite-sink"
    Config = SqliteSinkConfig
    config: SqliteSinkConfig

    def _open(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.config.path, check_same_thread=False)
        db.execute(f"CREATE TABLE IF NOT EXISTS {self.config.table} (trace_id TEXT, data TEXT)")
        return db

    def _insert(self, rows: list[tuple[str, str]]) -> None:
        with self.db:
            self.db.executemany(f"INSERT INTO {self.config.table} VALUES (?, ?)", rows)

    async def setup(self) -> None:
        self.db = await self.ctx.run_blocking(self._open)
        self.pending: list[tuple[str, str]] = []

    async def write(self, record: Record) -> None:
        self.pending.append((record.trace_id, json.dumps(record.data, ensure_ascii=False)))
        if len(self.pending) >= self.config.commit_every:     # 有界缓冲
            await self.flush()

    async def flush(self) -> None:
        if self.pending:
            rows, self.pending = self.pending, []
            await self.ctx.run_blocking(self._insert, rows)

    async def teardown(self) -> None:
        await self.ctx.run_blocking(self.db.close)
```

## 12. 常见问题

| 现象 | 原因与处理 |
|------|------------|
| `unknown plugin 'x' (did you mean ...)` | 插件没有被注册：检查 `plugin_paths` 是否相对配置文件，或者加 `--plugin-dir`；用 `plugins list --plugin-dir ...` 确认 |
| `duplicate plugin id 'x': defined in A and B` | 两个插件 ID 相同，修改其中一个的 `plugin_id` |
| `failed to import plugin.py: ...` | 插件代码有语法或导入错误，信息中包含文件路径和异常 |
| `read must be an async generator (use 'yield')` | `read()` 写成了普通协程，改为 `async def read(self): ... yield ...` |
| `X.process must be declared with 'async def'` | 所有钩子都必须是 `async def` |
| `params.foo: unknown key (allowed: ...)` | 配置里的参数名与 `Config` 字段不一致 |
| 吞吐不高、内存上涨 | 对照第 10 节背压守则：是否阻塞了事件循环，或者在内部无界缓存了数据 |
