"""Test helpers for plugin authors.

They run your plugin inside the *real* kernel runtime (bounded queues, dead-letter
boundary, flush/teardown ordering) between an in-memory source and sink::

    from pathlib import Path
    from pipeline_engine.testing import load_plugin, run_processor

    Plugin = load_plugin(Path(__file__).parent)

    def test_it():
        result = run_processor(Plugin, {"pattern": "a+"}, [{"msg": "aaa"}])
        assert result.outputs == [{"msg": "aaa", "route": "match"}]
        assert result.dead_letters == []
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from .kernel.config import EngineSettings, format_validation_error
from .kernel.context import StageInfo
from .kernel.contracts import Plugin, PluginConfig, Processor, Sink, Source
from .kernel.errors import ConfigError
from .kernel.record import Record
from .kernel.registry import load_plugin_dir
from .kernel.runtime import Pipeline, RunResult
from .kernel.validation import PipelineDefinition, PluginSlot, allowed_params

__all__ = [
    "ConfigError",
    "PluginRunResult",
    "arun_processor",
    "arun_sink",
    "arun_source",
    "load_plugin",
    "make_config",
    "run_processor",
    "run_sink",
    "run_source",
]


def load_plugin(plugin_dir: str | Path, plugin_id: str | None = None) -> type[Plugin]:
    """Load the plugin class from a plugin directory with the kernel's own loader."""
    classes = load_plugin_dir(Path(plugin_dir))
    if plugin_id is not None:
        for cls in classes:
            if cls.plugin_id == plugin_id:
                return cls
        raise LookupError(f"no plugin '{plugin_id}' in {plugin_dir}")
    if len(classes) != 1:
        raise LookupError(f"{plugin_dir} defines {len(classes)} plugins; pass plugin_id=")
    return classes[0]


def make_config(plugin_cls: type[Plugin], params: dict[str, Any] | None = None) -> PluginConfig:
    """Validate ``params`` exactly like ``pipeline-cli run`` does (raises ConfigError)."""
    try:
        return plugin_cls.Config.model_validate(params or {})
    except ValidationError as exc:
        raise ConfigError(
            format_validation_error(exc, prefix="params", allowed=allowed_params(plugin_cls.Config))
        ) from None


class _ListSourceConfig(PluginConfig):
    items: Any = ()


class _ListSource(Source):
    """In-memory source used by the harness (a list, or an async iterable to model timing)."""

    plugin_id = "testing-list-source"
    Config = _ListSourceConfig

    async def read(self) -> AsyncIterator[Any]:
        items = self.config.items
        if hasattr(items, "__aiter__"):
            async for item in items:
                yield item
        else:
            for item in items:
                yield item


class _CollectSinkConfig(PluginConfig):
    limit: int | None = None
    on_limit: Any = None


class _CollectSink(Sink):
    """In-memory sink used by the harness."""

    plugin_id = "testing-collect-sink"
    Config = _CollectSinkConfig

    async def setup(self) -> None:
        self.records: list[Record] = []

    async def write(self, record: Record) -> None:
        self.records.append(record)
        limit = self.config.limit
        if limit is not None and len(self.records) >= limit and self.config.on_limit:
            self.config.on_limit()


@dataclass
class PluginRunResult:
    outputs: list[dict[str, Any]]
    """``data`` of every record that reached the sink, in order."""
    records: list[Record]
    dead_letters: list[dict[str, Any]]
    """Dead-letter envelopes: ``{timestamp, plugin, stage, error, record, meta}``."""
    exit_code: int
    plugin: Plugin
    """The plugin instance under test (inspect its state after the run)."""
    result: RunResult = field(repr=False)


def _materialize(records: Any) -> Any:
    return records if hasattr(records, "__aiter__") else list(records)


def _slot(stage: str, cls: type[Plugin], config: PluginConfig) -> PluginSlot:
    pid = cls.plugin_id or cls.__name__.lower()
    return PluginSlot(StageInfo(stage, pid if stage != "dead_letter" else f"{pid}#dlq", pid), cls, config)


async def _run(
    source: PluginSlot,
    processors: list[PluginSlot],
    sink: PluginSlot,
    *,
    queue_size: int,
    timeout: float | None,
    stop_after: Callable[[Pipeline], None] | None = None,
) -> tuple[Pipeline, RunResult]:
    dlq = _slot("dead_letter", _CollectSink, _CollectSinkConfig())
    definition = PipelineDefinition(source, processors, sink, dlq, EngineSettings(queue_size=queue_size))
    pipeline = Pipeline(definition, install_signal_handlers=False)
    if stop_after is not None:
        stop_after(pipeline)
    timer = None
    if timeout is not None:
        timer = asyncio.get_running_loop().call_later(timeout, pipeline.request_stop, "test-timeout")
    try:
        result = await pipeline.run()
    finally:
        if timer is not None:
            timer.cancel()
    return pipeline, result


def _collected(pipeline: Pipeline, stage: str) -> list[Record]:
    return list(getattr(pipeline.instances[stage], "records", []))


async def arun_processor(
    plugin_cls: type[Processor],
    params: dict[str, Any] | None = None,
    records: Iterable[dict[str, Any] | Record] | AsyncIterable[Any] = (),
    *,
    queue_size: int = 16,
) -> PluginRunResult:
    config = make_config(plugin_cls, params)
    pipeline, result = await _run(
        _slot("source", _ListSource, _ListSourceConfig(items=_materialize(records))),
        [_slot("processors[0]", plugin_cls, config)],
        _slot("sink", _CollectSink, _CollectSinkConfig()),
        queue_size=queue_size,
        timeout=None,
    )
    out = _collected(pipeline, "sink")
    return PluginRunResult(
        outputs=[r.data for r in out],
        records=out,
        dead_letters=[r.data for r in _collected(pipeline, "dead_letter")],
        exit_code=result.exit_code,
        plugin=pipeline.instances["processors[0]"],
        result=result,
    )


async def arun_source(
    plugin_cls: type[Source],
    params: dict[str, Any] | None = None,
    *,
    limit: int | None = None,
    timeout: float | None = None,
    queue_size: int = 16,
) -> PluginRunResult:
    """Run a source until EOF, until ``limit`` records arrived, or until ``timeout`` seconds."""
    config = make_config(plugin_cls, params)
    holder: dict[str, Pipeline] = {}

    def on_limit() -> None:
        holder["p"].request_stop("test-limit")

    pipeline, result = await _run(
        _slot("source", plugin_cls, config),
        [],
        _slot("sink", _CollectSink, _CollectSinkConfig(limit=limit, on_limit=on_limit)),
        queue_size=queue_size,
        timeout=timeout,
        stop_after=lambda p: holder.__setitem__("p", p),
    )
    out = _collected(pipeline, "sink")
    return PluginRunResult(
        outputs=[r.data for r in out],
        records=out,
        dead_letters=[r.data for r in _collected(pipeline, "dead_letter")],
        exit_code=result.exit_code,
        plugin=pipeline.instances["source"],
        result=result,
    )


async def arun_sink(
    plugin_cls: type[Sink],
    params: dict[str, Any] | None = None,
    records: Iterable[dict[str, Any] | Record] | AsyncIterable[Any] = (),
    *,
    queue_size: int = 16,
) -> PluginRunResult:
    config = make_config(plugin_cls, params)
    pipeline, result = await _run(
        _slot("source", _ListSource, _ListSourceConfig(items=_materialize(records))),
        [],
        _slot("sink", plugin_cls, config),
        queue_size=queue_size,
        timeout=None,
    )
    return PluginRunResult(
        outputs=[],
        records=[],
        dead_letters=[r.data for r in _collected(pipeline, "dead_letter")],
        exit_code=result.exit_code,
        plugin=pipeline.instances["sink"],
        result=result,
    )


def run_processor(plugin_cls: type[Processor], params: dict[str, Any] | None = None,
                  records: Iterable[dict[str, Any] | Record] | AsyncIterable[Any] = (), **kwargs: Any) -> PluginRunResult:
    """Feed ``records`` through the processor; returns outputs and dead letters."""
    return asyncio.run(arun_processor(plugin_cls, params, records, **kwargs))


def run_source(plugin_cls: type[Source], params: dict[str, Any] | None = None, **kwargs: Any) -> PluginRunResult:
    """Collect what the source produces (pass ``limit=`` or ``timeout=`` for unbounded sources)."""
    return asyncio.run(arun_source(plugin_cls, params, **kwargs))


def run_sink(plugin_cls: type[Sink], params: dict[str, Any] | None = None,
             records: Iterable[dict[str, Any] | Record] | AsyncIterable[Any] = (), **kwargs: Any) -> PluginRunResult:
    """Write ``records`` into the sink; inspect side effects via ``result.plugin``."""
    return asyncio.run(arun_sink(plugin_cls, params, records, **kwargs))
