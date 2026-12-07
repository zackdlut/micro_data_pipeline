"""Config file parsing (YAML / JSON / TOML) and command-line overrides."""

from __future__ import annotations

import json
import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from pipeline_engine.kernel.config import PipelineSpec, parse_spec, set_by_path
from pipeline_engine.kernel.errors import ConfigError

FORMATS = {".yaml": "yaml", ".yml": "yaml", ".json": "json", ".toml": "toml"}

DEFAULT_DEAD_LETTER = {"plugin": "dead-letter-sink", "params": {"path": "dead_letter.jsonl"}}


def load_config_file(path: Path, fmt: str | None = None) -> dict[str, Any]:
    if not path.is_file():
        raise ConfigError(f"config file not found: {path}")
    fmt = fmt or FORMATS.get(path.suffix.lower())
    if fmt is None:
        raise ConfigError(
            f"cannot infer the config format of '{path.name}'; use a .yaml/.yml/.json/.toml extension or --format"
        )
    text = path.read_text(encoding="utf-8")
    try:
        if fmt == "yaml":
            data = yaml.safe_load(text)
        elif fmt == "json":
            data = json.loads(text)
        elif fmt == "toml":
            data = tomllib.loads(text)
        else:
            raise ConfigError(f"unsupported config format '{fmt}'")
    except (yaml.YAMLError, json.JSONDecodeError, tomllib.TOMLDecodeError) as exc:
        raise ConfigError(f"{path}: invalid {fmt.upper()}: {exc}") from None
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise ConfigError(f"{path}: the top level must be a mapping, got {type(data).__name__}")
    return data


def parse_cli_value(text: str) -> Any:
    """CLI values are YAML scalars/flow collections: ``10`` -> int, ``[a,b]`` -> list, ``x > 1`` -> str."""
    try:
        return yaml.safe_load(text) if text.strip() else ""
    except yaml.YAMLError:
        return text


def split_assignment(text: str, flag: str) -> tuple[str, Any]:
    if "=" not in text:
        raise ConfigError(f"{flag} expects KEY=VALUE, got '{text}'")
    key, _, value = text.partition("=")
    key = key.strip()
    if not key:
        raise ConfigError(f"{flag} expects KEY=VALUE, got '{text}'")
    return key, parse_cli_value(value)


@dataclass
class PluginFlag:
    """A plugin declared on the command line with ``--source/--processor/--sink/--dead-letter``."""

    slot: str
    plugin: str
    params: dict[str, Any] = field(default_factory=dict)


@dataclass
class LoadedSpec:
    spec: PipelineSpec
    plugin_paths: list[Path]
    config_path: Path | None


def build_spec(
    *,
    config: str | None,
    config_format: str | None = None,
    plugin_flags: list[PluginFlag] | None = None,
    overrides: list[str] | None = None,
    engine_overrides: dict[str, Any] | None = None,
    plugin_dirs: list[str] | None = None,
    default_dead_letter: bool = True,
) -> LoadedSpec:
    """Merge config file + CLI plugin flags + ``--set`` overrides into a validated spec."""
    raw: dict[str, Any] = {}
    config_path = None
    if config:
        config_path = Path(config)
        raw = load_config_file(config_path, config_format)

    flags = plugin_flags or []
    if any(f.slot == "processor" for f in flags):
        raw["processors"] = []
    for f in flags:
        entry = {"plugin": f.plugin, "params": dict(f.params)}
        if f.slot == "processor":
            raw.setdefault("processors", []).append(entry)
        else:
            raw[f.slot] = entry

    for key, value in (engine_overrides or {}).items():
        if value is not None:
            raw.setdefault("engine", {})[key] = value
    for item in overrides or []:
        key, value = split_assignment(item, "--set")
        set_by_path(raw, key, value)

    if not config and "source" not in raw and "sink" not in raw:
        raise ConfigError("nothing to run: pass --config FILE, or --source ID ... --sink ID")
    if default_dead_letter and raw.get("dead_letter") is None:
        raw["dead_letter"] = json.loads(json.dumps(DEFAULT_DEAD_LETTER))

    spec = parse_spec(raw)

    base = config_path.parent if config_path else Path.cwd()
    paths = [(base / p).resolve() for p in spec.plugin_paths]
    paths += [Path(p).resolve() for p in plugin_dirs or []]
    env = os.environ.get("PIPELINE_PLUGIN_PATH", "")
    paths += [Path(p).resolve() for p in env.split(os.pathsep) if p.strip()]
    return LoadedSpec(spec=spec, plugin_paths=paths, config_path=config_path)
