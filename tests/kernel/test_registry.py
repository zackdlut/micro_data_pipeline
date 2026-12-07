"""Plugin discovery, ID conflicts and contract checks."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from pipeline_engine.cli.main import BUILTIN_DIR
from pipeline_engine.cli.scaffold import scaffold_plugin
from pipeline_engine.kernel.errors import PluginLoadError
from pipeline_engine.kernel.registry import (
    PLUGIN_LAYOUT,
    PluginRegistry,
    check_plugin_layout,
    contract_problems,
    load_plugin_dir,
)
from pipeline_engine.sdk import Processor, Sink, Source
from tests.support import EXAMPLES, builtin_registry

BUILTINS = {
    "source": ["http-poll-source", "jsonl-source", "synthetic-source", "ws-sub-source"],
    "processor": ["batch-aggregator", "explode", "field-mapper", "filter"],
    "sink": ["dead-letter-sink", "file-sink", "stdout-sink"],
}


def write_plugin(directory: Path, body: str) -> Path:
    directory.mkdir(parents=True)
    (directory / "__init__.py").write_text("")
    (directory / "plugin.py").write_text(textwrap.dedent(body))
    return directory


def test_all_eleven_builtins_are_discovered_through_the_directory_loader():
    registry = builtin_registry()
    by_type: dict[str, list[str]] = {}
    for entry in registry.entries():
        assert entry.origin == "builtin"
        by_type.setdefault(entry.plugin_type, []).append(entry.plugin_id)
        assert entry.description and not entry.description.startswith("TODO")
    assert by_type == BUILTINS


def test_builtins_import_under_their_canonical_package():
    entry = builtin_registry().get("filter")
    assert entry is not None
    assert entry.cls.__module__ == "pipeline_engine.plugins.filter.plugin"


def test_external_directory_and_single_plugin_path(tmp_path):
    scaffold_plugin("processor", "my-proc", tmp_path)
    registry = PluginRegistry.discover([BUILTIN_DIR], [tmp_path], entry_points=False)
    assert registry.get("my-proc").origin == "external"
    single = PluginRegistry.discover([], [tmp_path / "my_proc"], entry_points=False)
    assert single.ids() == ["my-proc"]


def test_external_plugins_with_relative_imports(tmp_path):
    plugin_dir = write_plugin(tmp_path / "rel_plugin", """
        from pipeline_engine.sdk import Processor
        from .helpers import upper

        class Upper(Processor):
            plugin_id = "upper"
            async def process(self, record, emit):
                await emit({k: upper(v) for k, v in record.data.items()})
    """)
    (plugin_dir / "helpers.py").write_text("def upper(v):\n    return v.upper() if isinstance(v, str) else v\n")
    [cls] = load_plugin_dir(plugin_dir)
    assert cls.plugin_id == "upper"


def test_duplicate_id_fails_fast_with_both_locations(tmp_path):
    clone = write_plugin(tmp_path / "my_filter", """
        from pipeline_engine.sdk import Processor

        class Clone(Processor):
            plugin_id = "filter"
            async def process(self, record, emit):
                await emit(record)
    """)
    with pytest.raises(PluginLoadError) as info:
        PluginRegistry.discover([BUILTIN_DIR], [tmp_path], entry_points=False)
    message = info.value.render()
    assert "duplicate plugin id 'filter'" in message
    assert str(BUILTIN_DIR / "filter") in message and str(clone) in message


def test_missing_plugin_path_and_import_errors_are_reported(tmp_path):
    with pytest.raises(PluginLoadError, match="plugin path does not exist"):
        PluginRegistry.discover([], [tmp_path / "nope"], entry_points=False)
    write_plugin(tmp_path / "broken", "import does_not_exist_anywhere\n")
    with pytest.raises(PluginLoadError, match="failed to import plugin.py: ModuleNotFoundError"):
        PluginRegistry.discover([], [tmp_path], entry_points=False)


def test_contract_violations_are_explained():
    class BadSource(Source):
        plugin_id = "Bad_Source"

        async def read(self):  # a coroutine, not an async generator
            return None

    class SyncProcessor(Processor):
        plugin_id = "sync-proc"

        def process(self, record, emit):  # type: ignore[override]
            return None

    class LazySink(Sink):
        plugin_id = "lazy-sink"

    problems = contract_problems(BadSource) + contract_problems(SyncProcessor) + contract_problems(LazySink)
    text = "\n".join(problems)
    assert "BadSource.plugin_id must be kebab-case" in text
    assert "BadSource.read must be an async generator" in text
    assert "SyncProcessor.process must be declared with 'async def'" in text
    assert "LazySink must implement async write()" in text


def test_layout_checker_reports_missing_files(tmp_path):
    d = write_plugin(tmp_path / "half", """
        from pipeline_engine.sdk import Sink

        class Half(Sink):
            plugin_id = "half-sink"
            async def write(self, record):
                pass
    """)
    assert check_plugin_layout(d) == ["missing README.md", "missing test_plugin.py"]


@pytest.mark.parametrize("plugin_dir", sorted(p for p in BUILTIN_DIR.iterdir() if (p / "plugin.py").exists()),
                         ids=lambda p: p.name)
def test_dogfooding_builtin_follows_the_scaffold_layout(plugin_dir, tmp_path):
    """Every built-in passes the same layout/contract check and still carries the
    scaffold-generated ``__init__.py`` byte for byte."""
    assert check_plugin_layout(plugin_dir) == []
    [cls] = load_plugin_dir(plugin_dir)
    assert plugin_dir.name == cls.plugin_id.replace("-", "_")
    fresh = scaffold_plugin(cls.plugin_type, cls.plugin_id, tmp_path, class_name=cls.__name__)
    assert (plugin_dir / "__init__.py").read_text() == (fresh.directory / "__init__.py").read_text()


@pytest.mark.parametrize("plugin_type", ["source", "processor", "sink"])
def test_dogfooding_fresh_scaffold_passes_the_same_checks(tmp_path, plugin_type):
    result = scaffold_plugin(plugin_type, f"fresh-{plugin_type}", tmp_path)
    assert sorted(p.name for p in result.directory.iterdir()) == sorted(PLUGIN_LAYOUT)
    assert check_plugin_layout(result.directory) == []
    [cls] = load_plugin_dir(result.directory)
    assert cls.plugin_type == plugin_type and contract_problems(cls) == []


def test_example_plugins_follow_the_layout():
    for name in ("regex_router", "slow_sink"):
        assert check_plugin_layout(EXAMPLES / "plugins" / name) == []
