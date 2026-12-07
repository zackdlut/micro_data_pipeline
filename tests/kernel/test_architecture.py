"""Architecture guards: the kernel stays domain-agnostic, plugins use only the SDK."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

from pipeline_engine.cli.main import BUILTIN_DIR
from tests.support import EXAMPLES, ROOT, cli_env

PKG = ROOT / "src" / "pipeline_engine"
KERNEL_FORBIDDEN = ("pipeline_engine.plugins", "pipeline_engine.cli", "aiohttp", "yaml", "tomllib")


def imported_modules(path: Path, package: str) -> set[str]:
    """Absolute names of every module imported by ``path`` (relative imports resolved)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = package.split(".")
                base = base[: len(base) - node.level + 1]
                found.add(".".join([*base, node.module] if node.module else base))
            else:
                found.add(node.module or "")
    return found


@pytest.mark.parametrize("path", sorted((PKG / "kernel").glob("*.py")), ids=lambda p: p.name)
def test_kernel_imports_no_plugins_transports_or_formats(path):
    bad = [m for m in imported_modules(path, "pipeline_engine.kernel")
           if any(m == f or m.startswith(f + ".") for f in KERNEL_FORBIDDEN)]
    assert bad == [], f"{path.name} imports {bad}"


def test_loading_the_kernel_pulls_in_no_plugin_code():
    code = (
        "import sys\n"
        "import pipeline_engine.kernel.runtime, pipeline_engine.kernel.registry, pipeline_engine.sdk\n"
        "print(sorted(m for m in sys.modules if m.startswith(('aiohttp', 'yaml', 'pipeline_engine.plugins', "
        "'pipeline_engine.cli'))))\n"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=cli_env(), check=True)
    assert out.stdout.strip() == "[]"


def test_network_plugins_import_aiohttp_lazily():
    code = (
        "import sys\n"
        "from pathlib import Path\n"
        "from pipeline_engine.kernel.registry import PluginRegistry\n"
        "from pipeline_engine.cli.main import BUILTIN_DIR\n"
        "r = PluginRegistry.discover([BUILTIN_DIR], [], entry_points=False)\n"
        "assert 'http-poll-source' in r.ids() and 'ws-sub-source' in r.ids()\n"
        "print('aiohttp' in sys.modules)\n"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=cli_env(), check=True)
    assert out.stdout.strip() == "False"


PLUGIN_FILES = sorted(
    p for d in (BUILTIN_DIR, EXAMPLES / "plugins") for p in d.glob("*/*.py") if p.name != "test_plugin.py"
)


@pytest.mark.parametrize("path", PLUGIN_FILES, ids=lambda p: f"{p.parent.name}/{p.name}")
def test_plugins_only_use_the_public_sdk(path):
    package = f"pipeline_engine.plugins.{path.parent.name}"
    internal = [m for m in imported_modules(path, package)
                if m.startswith("pipeline_engine.") and not m.startswith((package, "pipeline_engine.sdk"))]
    assert internal == [], f"{path} imports kernel internals {internal}; use pipeline_engine.sdk"


def test_sdk_exports_the_whole_plugin_contract():
    from pipeline_engine import sdk

    for name in ("Source", "Processor", "Sink", "PluginConfig", "Record", "Emit", "RecordError",
                 "FatalPluginError", "PluginContext", "Field"):
        assert name in sdk.__all__
