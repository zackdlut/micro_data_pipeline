"""Topology and plugin-parameter validation (fail-fast, before any data flows)."""

from __future__ import annotations

import difflib
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pydantic import ValidationError

from .config import EngineSettings, PipelineSpec, PluginSpec, format_validation_error
from .context import StageInfo
from .contracts import Plugin, PluginConfig
from .errors import ConfigError

if TYPE_CHECKING:
    from .registry import PluginRegistry


@dataclass
class PluginSlot:
    info: StageInfo
    cls: type[Plugin]
    config: PluginConfig


@dataclass
class PipelineDefinition:
    source: PluginSlot
    processors: list[PluginSlot]
    sink: PluginSlot
    dead_letter: PluginSlot | None
    engine: EngineSettings

    def slots(self) -> list[PluginSlot]:
        out = [self.source, *self.processors, self.sink]
        if self.dead_letter is not None:
            out.append(self.dead_letter)
        return out

    def describe(self) -> str:
        chain = " -> ".join(s.info.name for s in [self.source, *self.processors, self.sink])
        dlq = self.dead_letter.info.name if self.dead_letter else "stderr"
        return f"{chain}  (dead letters -> {dlq})"


def allowed_params(config_cls: type[PluginConfig]) -> list[str]:
    return [f.alias or name for name, f in config_cls.model_fields.items()]


def suggest(plugin_id: str, known: list[str]) -> str:
    close = difflib.get_close_matches(plugin_id, known, n=1, cutoff=0.6)
    if close:
        return f" (did you mean '{close[0]}'?)"
    return " (run `pipeline-cli plugins list` to see available plugins)"


def build_definition(spec: PipelineSpec, registry: PluginRegistry) -> PipelineDefinition:
    """Resolve plugin ids, check slot types and validate every plugin's params.

    All problems are collected and raised together as a single ``ConfigError``.
    """
    errors: list[str] = []
    used_names: dict[str, str] = {}

    def bind(stage: str, expected: str, pspec: PluginSpec, default_name: str) -> PluginSlot | None:
        entry = registry.get(pspec.plugin)
        if entry is None:
            errors.append(f"{stage}.plugin: unknown plugin '{pspec.plugin}'{suggest(pspec.plugin, registry.ids())}")
            return None
        if entry.plugin_type != expected:
            errors.append(
                f"{stage}.plugin: '{pspec.plugin}' is a {entry.plugin_type} plugin, "
                f"but this slot expects a {expected}"
            )
            return None
        label = f"{stage} ({pspec.plugin})"
        try:
            config = entry.cls.Config.model_validate(pspec.params)
        except ValidationError as exc:
            errors.extend(format_validation_error(exc, prefix=f"{label}.params", allowed=allowed_params(entry.cls.Config)))
            return None
        except Exception as exc:  # validators may raise arbitrary errors
            errors.append(f"{label}.params: {exc}")
            return None
        name = pspec.name or default_name
        if name in used_names:
            errors.append(f"{stage}.name: instance name '{name}' is already used by {used_names[name]}")
            return None
        used_names[name] = stage
        return PluginSlot(StageInfo(stage, name, pspec.plugin), entry.cls, config)

    def unique_default(pspec: PluginSpec, suffix: str) -> str:
        if pspec.name:
            return pspec.name
        return f"{pspec.plugin}#{suffix}" if pspec.plugin in used_names else pspec.plugin

    source = bind("source", "source", spec.source, unique_default(spec.source, "source"))
    processors = []
    repeated = {p.plugin for p in spec.processors if sum(q.plugin == p.plugin for q in spec.processors) > 1}
    for i, p in enumerate(spec.processors):
        name = p.name or (f"{p.plugin}#{i}" if p.plugin in repeated else unique_default(p, str(i)))
        processors.append(bind(f"processors[{i}]", "processor", p, name))
    sink = bind("sink", "sink", spec.sink, unique_default(spec.sink, "sink"))
    dead_letter = None
    if spec.dead_letter is not None:
        dead_letter = bind("dead_letter", "sink", spec.dead_letter, unique_default(spec.dead_letter, "dlq"))

    if errors:
        raise ConfigError(errors)
    assert source is not None and sink is not None
    return PipelineDefinition(
        source=source,
        processors=[p for p in processors if p is not None],
        sink=sink,
        dead_letter=dead_letter,
        engine=spec.engine,
    )
