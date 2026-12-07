"""CLI surface: help, validate, plugins list/describe/check, new-plugin, run."""

from __future__ import annotations

import json
import subprocess

import pytest

from pipeline_engine.cli.main import BUILTIN_DIR, main
from tests.support import EXAMPLES, ROOT, cli_cmd, cli_env, read_jsonl, run_cli, summary_from


def call(capsys, *argv: str) -> tuple[int, str, str]:
    try:
        code = main(list(argv))
    except SystemExit as exc:  # argparse --help / usage errors
        code = int(exc.code or 0)
    out, err = capsys.readouterr()
    return code, out, err


# --------------------------------------------------------------------------- help


def test_top_level_help_points_to_next_steps(capsys):
    code, out, _ = call(capsys, "--help")
    assert code == 0
    for text in ("run", "validate", "new-plugin", "plugins", "pipeline-cli plugins list",
                 "pipeline-cli new-plugin --type processor --name regex-router --output ./plugins/"):
        assert text in out
    assert call(capsys)[0] == 0, "no arguments prints help"


def test_run_help_documents_config_signals_and_exit_codes(capsys):
    code, out, _ = call(capsys, "run", "--help")
    assert code == 0
    for text in ("--config", "--set", "-p KEY=VALUE", "--plugin-dir", "--metrics-interval", "SIGINT/SIGTERM",
                 "0 = success", "2 = invalid config", "130 = forced exit", "dead_letter"):
        assert text in out, text


def test_new_plugin_help_lists_generated_files(capsys):
    code, out, _ = call(capsys, "new-plugin", "--help")
    assert code == 0
    for text in ("--type", "--name", "--output", "__init__.py", "plugin.py", "README.md", "test_plugin.py"):
        assert text in out


def test_version(capsys):
    code, out, _ = call(capsys, "--version")
    assert code == 0 and out.startswith("pipeline-cli ")


# --------------------------------------------------------------------------- validate


def test_validate_ok(capsys):
    code, out, _ = call(capsys, "validate", "--config", str(EXAMPLES / "quickstart.yaml"))
    assert code == 0
    assert out.startswith("OK: jsonl-source -> normalize -> paid-orders -> one-row-per-item -> stdout-sink")
    assert "processors[1]   filter" in out


def test_validate_reports_every_error_and_exits_2(capsys, tmp_path):
    cfg = tmp_path / "bad.yaml"
    cfg.write_text(
        "source: {plugin: synthetic-sorce, params: {count: 10}}\n"
        "processors:\n"
        "  - {plugin: filter, params: {expr: 'amount >>> 1'}}\n"
        "  - {plugin: field-mapper, params: {cast: {amount: money}}}\n"
        "sink: {plugin: file-sink, params: {pth: out.jsonl}}\n"
    )
    code, out, err = call(capsys, "validate", "--config", str(cfg))
    assert code == 2 and out == ""
    assert "Invalid pipeline configuration (5 errors)" in err
    assert "did you mean 'synthetic-source'?" in err
    assert "processors[0] (filter).params.expr" in err
    assert "processors[1] (field-mapper).params.cast.amount" in err
    assert "sink (file-sink).params.pth: unknown key (allowed: path, mode" in err
    assert "sink (file-sink).params.path: required key is missing" in err


def test_validate_plugin_flags_and_overrides(capsys):
    code, out, _ = call(capsys, "validate", "--source", "synthetic-source", "-p", "count=5", "-p", "user.x=1",
                        "--sink", "stdout-sink")
    assert code == 2, "nested unknown params are rejected too"
    code, out, _ = call(capsys, "validate", "--config", str(EXAMPLES / "quickstart.yaml"),
                        "--set", "processors[1].params.expr=amount > 1000", "--queue-size", "16")
    assert code == 0 and '"expr": "amount > 1000"' in out


def test_param_flag_requires_a_preceding_plugin(capsys):
    code, _, err = call(capsys, "validate", "-p", "count=5", "--source", "synthetic-source")
    assert code == 2 and "-p/--param must follow" in err


def test_missing_config_file(capsys):
    code, _, err = call(capsys, "validate", "--config", "nope.yaml")
    assert code == 2 and "config file not found" in err


# --------------------------------------------------------------------------- plugins


def test_plugins_list_shows_builtins_and_custom_plugins(capsys):
    code, out, _ = call(capsys, "plugins", "list")
    assert code == 0
    assert sum(" builtin " in line for line in out.splitlines()) == 11
    code, out, _ = call(capsys, "plugins", "list", "--json", "--plugin-dir", str(EXAMPLES / "plugins"))
    entries = {e["id"]: e for e in json.loads(out)}
    assert entries["regex-router"]["origin"] == "external" and entries["regex-router"]["type"] == "processor"
    assert entries["slow-sink"]["type"] == "sink"
    assert len(entries) == 13


def test_plugins_list_reads_plugin_paths_from_config(capsys):
    code, out, _ = call(capsys, "plugins", "list", "--config", str(EXAMPLES / "slow-sink.yaml"))
    assert code == 0 and "slow-sink" in out


def test_plugins_describe(capsys):
    code, out, _ = call(capsys, "plugins", "describe", "batch-aggregator")
    assert code == 0
    assert "batch-aggregator (processor, builtin)" in out
    assert "batch_size: integer  (default: 100)" in out
    assert "Example:" in out and "- plugin: batch-aggregator" in out
    code, out, _ = call(capsys, "plugins", "describe", "filter", "--json")
    schema = json.loads(out)["params_schema"]
    assert schema["required"] == ["expr"] and schema["additionalProperties"] is False
    code, _, err = call(capsys, "plugins", "describe", "filtr")
    assert code == 2 and "did you mean 'filter'?" in err


def test_plugins_check(capsys, tmp_path):
    dirs = sorted(str(p) for p in BUILTIN_DIR.iterdir() if (p / "plugin.py").exists())
    code, out, _ = call(capsys, "plugins", "check", *dirs)
    assert code == 0 and out.count("OK   ") == 11
    broken = tmp_path / "broken"
    broken.mkdir()
    (broken / "plugin.py").write_text("from pipeline_engine.sdk import Sink\nclass S(Sink):\n    plugin_id = 'S'\n")
    code, out, _ = call(capsys, "plugins", "check", str(broken))
    assert code == 1
    assert "missing README.md" in out and "kebab-case" in out and "must implement async write()" in out


# --------------------------------------------------------------------------- new-plugin


def test_new_plugin_generates_a_runnable_plugin(capsys, tmp_path):
    code, out, _ = call(capsys, "new-plugin", "--type", "processor", "--name", "regex-router",
                        "--output", str(tmp_path / "plugins"))
    assert code == 0
    d = tmp_path / "plugins" / "regex_router"
    assert sorted(p.name for p in d.iterdir()) == ["README.md", "__init__.py", "plugin.py", "test_plugin.py"]
    source = (d / "plugin.py").read_text()
    for hook in ("async def setup", "async def process", "async def on_tick", "async def flush",
                 "async def teardown", "class RegexRouterConfig(PluginConfig)", "# TODO: implement business logic"):
        assert hook in source
    assert "Next steps:" in out and "plugins check" in out and "--plugin-dir" in out
    code, out, _ = call(capsys, "plugins", "check", str(d))
    assert code == 0


def test_new_plugin_rejects_bad_names_and_existing_dirs(capsys, tmp_path):
    code, _, err = call(capsys, "new-plugin", "--type", "sink", "--name", "My_Sink", "--output", str(tmp_path))
    assert code == 2 and "kebab-case" in err
    assert call(capsys, "new-plugin", "--type", "sink", "--name", "my-sink", "--output", str(tmp_path))[0] == 0
    code, _, err = call(capsys, "new-plugin", "--type", "sink", "--name", "my-sink", "--output", str(tmp_path))
    assert code == 2 and "--force" in err
    assert call(capsys, "new-plugin", "--type", "sink", "--name", "my-sink", "--output", str(tmp_path), "--force")[0] == 0
    code, _, err = call(capsys, "new-plugin", "--type", "sink", "--name", "file-sink", "--output", str(tmp_path))
    assert code == 0 and "also the id of a built-in plugin" in err


def test_scaffold_alias(capsys, tmp_path):
    assert call(capsys, "scaffold", "--type", "source", "--name", "my-src", "--output", str(tmp_path))[0] == 0
    assert (tmp_path / "my_src" / "plugin.py").exists()


# --------------------------------------------------------------------------- run (subprocess)


def test_run_entirely_from_cli_flags(tmp_path):
    dlq = tmp_path / "dlq.jsonl"
    proc = run_cli("run", "--source", "synthetic-source", "-p", "count=200", "-p", "seed=5", "-p", "poison_ratio=0.1",
                   "--processor", "field-mapper", "-p", "cast.amount=float", "-p", "drop=[tags]",
                   "--processor", "filter", "-p", "expr=status == \"active\"",
                   "--sink", "stdout-sink", "--dead-letter", "dead-letter-sink", "-p", f"path={dlq}")
    assert proc.returncode == 0, proc.stderr
    rows = [json.loads(line) for line in proc.stdout.splitlines()]
    assert rows and all(r["status"] == "active" and isinstance(r["amount"], float) and "tags" not in r for r in rows)
    dead = read_jsonl(dlq)
    assert dead and all(d["plugin"] == "field-mapper" for d in dead)
    summary = summary_from(proc.stderr)
    assert summary["stages"]["synthetic-source"]["out"] == 200
    assert summary["stages"]["field-mapper"]["dead_lettered"] == len(dead)


def test_run_reads_stdin_and_honours_set_overrides():
    lines = "\n".join(json.dumps({"n": i, "status": "active" if i % 2 else "x"}) for i in range(10)) + "\n{oops\n"
    proc = run_cli("run", "--source", "jsonl-source", "--processor", "filter", "-p", "expr=true",
                   "--sink", "stdout-sink", "--dead-letter", "stdout-sink",
                   "--set", 'processors[0].params.expr=status == "active"', input=lines)
    assert proc.returncode == 0, proc.stderr
    rows = [json.loads(line) for line in proc.stdout.splitlines()]
    data = [r for r in rows if "n" in r]
    dead = [r for r in rows if "error" in r]
    assert [r["n"] for r in data] == [1, 3, 5, 7, 9]
    assert len(dead) == 1 and dead[0]["record"]["line_number"] == 11


def test_run_config_error_exits_2_before_any_output():
    proc = run_cli("run", "--source", "jsonl-source", "-p", "path=x.jsonl", "-p", "buffer=1", "--sink", "stdout-sink")
    assert proc.returncode == 2
    assert proc.stdout == ""
    assert "source (jsonl-source).params.buffer: unknown key" in proc.stderr


def test_run_startup_failure_exits_2(tmp_path):
    proc = run_cli("run", "--source", "jsonl-source", "-p", f"path={tmp_path / 'missing.jsonl'}",
                   "--sink", "stdout-sink", "--dead-letter", "stdout-sink")
    assert proc.returncode == 2
    assert "pipeline startup failed" in proc.stderr and "missing.jsonl" in proc.stderr


def test_closed_stdout_pipe_stops_an_unbounded_run(tmp_path):
    proc = subprocess.Popen(cli_cmd("run", "--source", "synthetic-source", "-p", "count=null", "--sink", "stdout-sink",
                                    "--dead-letter", "dead-letter-sink", "-p", f"path={tmp_path / 'dlq.jsonl'}"),
                            cwd=ROOT, env=cli_env(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert proc.stdout is not None
    first = proc.stdout.readline()
    assert json.loads(first)["id"] == 0
    proc.stdout.close()  # like `| head -1`
    try:
        _, err = proc.communicate(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        pytest.fail("pipeline kept running after stdout was closed")
    assert proc.returncode == 1
    assert "fatal:stdout-sink" in err
