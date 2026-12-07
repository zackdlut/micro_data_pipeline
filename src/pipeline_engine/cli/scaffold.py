"""``pipeline-cli new-plugin``: generate a plugin directory from templates."""

from __future__ import annotations

import keyword
from dataclasses import dataclass
from importlib import resources
from pathlib import Path

from pipeline_engine.kernel.errors import ConfigError
from pipeline_engine.kernel.registry import PLUGIN_ID_RE, PLUGIN_LAYOUT

PLUGIN_TYPES = ("source", "processor", "sink")


@dataclass
class ScaffoldResult:
    directory: Path
    files: list[Path]
    plugin_id: str
    class_name: str
    plugin_type: str


def class_name_for(plugin_id: str) -> str:
    return "".join(part.capitalize() for part in plugin_id.split("-"))


def _template(plugin_type: str, filename: str) -> str:
    root = resources.files("pipeline_engine.cli") / "templates"
    specific = root / plugin_type / f"{filename}.tmpl"
    path = specific if specific.is_file() else root / f"{filename}.tmpl"
    return path.read_text(encoding="utf-8")


def scaffold_plugin(plugin_type: str, name: str, output: Path, *, force: bool = False,
                    class_name: str | None = None) -> ScaffoldResult:
    if plugin_type not in PLUGIN_TYPES:
        raise ConfigError(f"--type must be one of {', '.join(PLUGIN_TYPES)}, got '{plugin_type}'")
    if not PLUGIN_ID_RE.match(name):
        raise ConfigError(
            f"--name must be kebab-case: lowercase letters/digits separated by '-' (e.g. 'regex-router'), got '{name}'"
        )
    dir_name = name.replace("-", "_")
    if keyword.iskeyword(dir_name):
        raise ConfigError(f"--name '{name}' maps to the Python keyword '{dir_name}'; choose another name")
    cls_name = class_name or class_name_for(name)
    if not cls_name.isidentifier() or keyword.iskeyword(cls_name):
        raise ConfigError(f"--class-name '{cls_name}' is not a valid Python identifier")

    target = output / dir_name
    if target.exists() and any(target.iterdir()) and not force:
        raise ConfigError(f"{target} already exists and is not empty (use --force to overwrite)")
    target.mkdir(parents=True, exist_ok=True)

    replacements = {
        "__PLUGIN_ID__": name,
        "__CLASS_NAME__": cls_name,
        "__PLUGIN_TYPE__": plugin_type,
        "__DIR_NAME__": dir_name,
    }
    written = []
    for filename in PLUGIN_LAYOUT:
        text = _template(plugin_type, filename)
        for key, value in replacements.items():
            text = text.replace(key, value)
        path = target / filename
        path.write_text(text, encoding="utf-8")
        written.append(path)
    return ScaffoldResult(target, written, name, cls_name, plugin_type)
