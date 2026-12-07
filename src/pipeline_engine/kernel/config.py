"""Declarative pipeline specification (format-agnostic: input is a plain mapping)."""

from __future__ import annotations

import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .errors import ConfigError


class PluginSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    plugin: str = Field(description="Plugin id, e.g. 'jsonl-source'")
    name: str | None = Field(default=None, description="Instance name used in logs and dead letters")
    params: dict[str, Any] = Field(default_factory=dict, description="Plugin specific parameters")


class EngineSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    queue_size: int = Field(default=128, ge=1, le=1_000_000, description="Capacity of each inter-stage queue")
    metrics_interval: float = Field(default=0.0, ge=0, description="Seconds between metrics lines on stderr (0 = off)")
    shutdown_timeout: float | None = Field(default=None, gt=0, description="Max seconds to drain after a stop request")
    log_level: Literal["debug", "info", "warning", "error"] = "info"


class PipelineSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1] = 1
    plugin_paths: list[str] = Field(default_factory=list)
    engine: EngineSettings = Field(default_factory=EngineSettings)
    source: PluginSpec
    processors: list[PluginSpec] = Field(default_factory=list)
    sink: PluginSpec
    dead_letter: PluginSpec | None = None


def format_loc(loc: tuple[Any, ...]) -> str:
    out = ""
    for part in loc:
        if isinstance(part, int):
            out += f"[{part}]"
        else:
            out += f".{part}" if out else str(part)
    return out


def format_validation_error(exc: ValidationError, prefix: str = "", allowed: list[str] | None = None) -> list[str]:
    """Turn a pydantic error into one human readable line per problem."""
    lines = []
    for err in exc.errors():
        loc = format_loc(tuple(err["loc"]))
        where = ".".join(p for p in (prefix, loc) if p)
        msg = err["msg"].removeprefix("Value error, ").removeprefix("Assertion failed, ")
        kind = err["type"]
        if kind == "extra_forbidden":
            msg = "unknown key"
            if allowed is not None:
                msg += f" (allowed: {', '.join(allowed) or 'none'})"
        elif kind == "missing":
            msg = "required key is missing"
        elif "input" in err and kind not in ("model_type",):
            shown = repr(err["input"])
            if len(shown) <= 60:
                msg += f" (got {shown})"
        lines.append(f"{where}: {msg}" if where else msg)
    return lines


def parse_spec(raw: dict[str, Any]) -> PipelineSpec:
    try:
        return PipelineSpec.model_validate(raw)
    except ValidationError as exc:
        raise ConfigError(format_validation_error(exc, allowed=None)) from None


_TOKEN = re.compile(r"([^.\[\]]+)|\[(\d+)\]")


def parse_dotted_path(path: str) -> list[str | int]:
    """``processors[0].params.expr`` -> ``['processors', 0, 'params', 'expr']``."""
    tokens: list[str | int] = []
    pos = 0
    path = path.strip()
    while pos < len(path):
        if path[pos] == ".":
            pos += 1
            continue
        m = _TOKEN.match(path, pos)
        if not m:
            raise ConfigError(f"invalid override path '{path}'")
        tokens.append(m.group(1) if m.group(1) is not None else int(m.group(2)))
        pos = m.end()
    if not tokens or not isinstance(tokens[0], str):
        raise ConfigError(f"invalid override path '{path}'")
    return tokens


def set_by_path(target: dict[str, Any], path: str, value: Any) -> None:
    """Apply a ``--set`` override in place, creating intermediate mappings."""
    tokens = parse_dotted_path(path)
    cur: Any = target
    for i, tok in enumerate(tokens):
        last = i == len(tokens) - 1
        nxt_default: Any = [] if (not last and isinstance(tokens[i + 1], int)) else {}
        if isinstance(tok, int):
            if not isinstance(cur, list):
                raise ConfigError(f"--set {path}: '{format_loc(tuple(tokens[:i]))}' is not a list")
            if tok > len(cur):
                raise ConfigError(f"--set {path}: index {tok} out of range (list has {len(cur)} items)")
            if tok == len(cur):
                cur.append(nxt_default)
            if last:
                cur[tok] = value
            else:
                if cur[tok] is None:
                    cur[tok] = nxt_default
                cur = cur[tok]
        else:
            if not isinstance(cur, dict):
                raise ConfigError(f"--set {path}: '{format_loc(tuple(tokens[:i]))}' is not a mapping")
            if last:
                cur[tok] = value
            else:
                if cur.get(tok) is None:
                    cur[tok] = nxt_default
                cur = cur[tok]
