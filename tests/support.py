"""Shared helpers: in-process pipelines built from inline plugins, and CLI subprocesses."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from pipeline_engine.cli.main import BUILTIN_DIR
from pipeline_engine.kernel.config import EngineSettings, parse_spec
from pipeline_engine.kernel.context import StageInfo
from pipeline_engine.kernel.registry import PluginRegistry
from pipeline_engine.kernel.runtime import Pipeline
from pipeline_engine.kernel.validation import PipelineDefinition, PluginSlot, build_definition
from pipeline_engine.sdk import Plugin, PluginConfig, Record, Sink, Source

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples"


def builtin_registry() -> PluginRegistry:
    return PluginRegistry.discover([BUILTIN_DIR], [], entry_points=False)


def definition(raw: dict[str, Any], registry: PluginRegistry | None = None) -> PipelineDefinition:
    return build_definition(parse_spec(raw), registry or builtin_registry())


def slot(stage: str, cls: type[Plugin], params: dict[str, Any] | None = None, name: str | None = None) -> PluginSlot:
    config = cls.Config.model_validate(params or {})
    return PluginSlot(StageInfo(stage, name or cls.plugin_id, cls.plugin_id), cls, config)


def make_pipeline(
    source: PluginSlot,
    processors: list[PluginSlot],
    sink: PluginSlot,
    dead_letter: PluginSlot | None = None,
    **engine: Any,
) -> Pipeline:
    d = PipelineDefinition(source, processors, sink, dead_letter, EngineSettings(**engine))
    return Pipeline(d, install_signal_handlers=False)


# --------------------------------------------------------------------------- inline plugins


class ItemsConfig(PluginConfig):
    items: Any = ()


class ListSource(Source):
    plugin_id = "list-source"
    Config = ItemsConfig

    async def read(self):
        for item in self.config.items:
            yield item


class CountConfig(PluginConfig):
    count: int | None = None


class CounterSource(Source):
    """Yields {"id": n}; unbounded when count is None. Tracks how many were produced."""

    plugin_id = "counter-source"
    Config = CountConfig

    async def setup(self) -> None:
        self.produced = 0

    async def read(self):
        n = 0
        while self.config.count is None or n < self.config.count:
            self.produced += 1
            yield {"id": n}
            n += 1


class CollectConfig(PluginConfig):
    delay: float = 0.0


class CollectSink(Sink):
    plugin_id = "collect-sink"
    Config = CollectConfig

    async def setup(self) -> None:
        self.records: list[Record] = []

    async def write(self, record: Record) -> None:
        if self.config.delay:
            await asyncio.sleep(self.config.delay)
        self.records.append(record)

    @property
    def data(self) -> list[dict[str, Any]]:
        return [r.data for r in self.records]


# --------------------------------------------------------------------------- CLI


def cli_env(**extra: str) -> dict[str, str]:
    env = dict(os.environ)
    env.pop("PIPELINE_PLUGIN_PATH", None)
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT / "src"), str(ROOT), env.get("PYTHONPATH", "")])
    env["PYTHONUNBUFFERED"] = "1"
    env.update(extra)
    return env


def cli_cmd(*args: str) -> list[str]:
    return [sys.executable, "-m", "pipeline_engine", *args]


def run_cli(*args: str, cwd: Path = ROOT, timeout: float = 120, input: str | None = None,
            env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cli_cmd(*args), cwd=cwd, env=env or cli_env(), capture_output=True, text=True,
                          timeout=timeout, input=input)


def spawn_cli(*args: str, cwd: Path = ROOT, env: dict[str, str] | None = None, **kwargs: Any) -> subprocess.Popen:
    return subprocess.Popen(cli_cmd(*args), cwd=cwd, env=env or cli_env(), text=True,
                            stdout=kwargs.pop("stdout", subprocess.PIPE), stderr=kwargs.pop("stderr", subprocess.PIPE),
                            **kwargs)


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def summary_from(stderr: str) -> dict[str, Any]:
    """The final ``{"event": "summary", ...}`` log line of a run."""
    for line in reversed(stderr.splitlines()):
        idx = line.find('{"event": "summary"')
        if idx >= 0:
            return json.loads(line[idx:])
    raise AssertionError(f"no summary line in stderr:\n{stderr[-2000:]}")
