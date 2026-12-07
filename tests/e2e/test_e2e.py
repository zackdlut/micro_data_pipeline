"""End-to-end scenarios: the real CLI as a subprocess, chaos inputs, signals, blind DX."""

from __future__ import annotations

import json
import random
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from tests.support import EXAMPLES, ROOT, cli_env, read_jsonl, run_cli, spawn_cli, summary_from


def wait_for(predicate, timeout: float = 20.0, interval: float = 0.05) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not met in time")


def finish(proc: subprocess.Popen, timeout: float = 30) -> tuple[str, str]:
    try:
        return proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
        pytest.fail(f"process did not exit in time; stderr tail:\n{err[-2000:]}")


# --------------------------------------------------------------------------- quickstart


@pytest.mark.parametrize("ext", ["yaml", "json", "toml"])
def test_quickstart_in_every_config_format(tmp_path, ext):
    dlq = tmp_path / "dlq.jsonl"
    proc = run_cli("run", "--config", str(EXAMPLES / f"quickstart.{ext}"), "--set", f"dead_letter.params.path={dlq}")
    assert proc.returncode == 0, proc.stderr
    rows = [json.loads(line) for line in proc.stdout.splitlines()]
    assert [(r["order_id"], r["item_index"]) for r in rows] == [(1, 0), (1, 1), (3, 0), (3, 1), (3, 2), (10, 0), (10, 1)]
    assert all(isinstance(r["amount"], float) and "customer" not in r and "internal_note" not in r for r in rows)
    dead = read_jsonl(dlq)
    assert [(d["plugin"], d["error"]["type"]) for d in dead] == [
        ("jsonl-source", "RecordError"), ("jsonl-source", "RecordError"),
        ("field-mapper", "RecordError"), ("explode", "RecordError"),
    ]
    assert dead[2]["record"]["order_id"] == 6 and dead[3]["record"]["order_id"] == 7


# --------------------------------------------------------------------------- chaos: files


def test_chaos_jsonl_every_poison_line_is_dead_lettered(tmp_path):
    rng = random.Random(42)
    path, out, dlq = tmp_path / "chaos.jsonl", tmp_path / "out.jsonl", tmp_path / "dlq.jsonl"
    expected = {"good": 0, "malformed": 0, "not_object": 0, "bad_type": 0, "too_long": 0}
    with open(path, "w") as fh:
        for i in range(5000):
            kind = rng.choices(list(expected), weights=[80, 8, 4, 6, 2])[0]
            expected[kind] += 1
            if kind == "good":
                fh.write(json.dumps({"id": i, "amount": str(rng.randint(1, 500)), "tags": ["a"]}) + "\n")
            elif kind == "malformed":
                fh.write(json.dumps({"id": i, "amount": "1"})[: rng.randint(1, 15)] + "\n")
            elif kind == "not_object":
                fh.write(rng.choice(["[1, 2]", "42", '"text"', "null", "true"]) + "\n")
            elif kind == "bad_type":
                fh.write(json.dumps({"id": i, "amount": rng.choice(["N/A", {"v": 1}, [1], True, "12abc"])}) + "\n")
            else:
                fh.write(json.dumps({"id": i, "amount": "1", "blob": "x" * 5000}) + "\n")
    proc = run_cli("run", "--source", "jsonl-source", "-p", f"path={path}", "-p", "max_line_bytes=4096",
                   "--processor", "field-mapper", "-p", "cast.amount=int",
                   "--processor", "filter", "-p", "expr=amount > 0",
                   "--sink", "file-sink", "-p", f"path={out}",
                   "--dead-letter", "dead-letter-sink", "-p", f"path={dlq}")
    assert proc.returncode == 0, proc.stderr
    dead = read_jsonl(dlq)
    by_plugin: dict[str, int] = {}
    for d in dead:
        by_plugin[d["plugin"]] = by_plugin.get(d["plugin"], 0) + 1
    assert by_plugin == {"jsonl-source": expected["malformed"] + expected["not_object"] + expected["too_long"],
                         "field-mapper": expected["bad_type"]}
    assert len(read_jsonl(out)) == expected["good"]
    assert summary_from(proc.stderr)["dead_letters"] == len(dead)


# --------------------------------------------------------------------------- chaos: network


def test_http_503_429_and_garbage_with_cursor_paging_deliver_each_item_once(tmp_path, mock_server):
    server = mock_server(items=300, page_size=20, fail_rate=0.35, malformed_rate=0.05, retry_after=0.01, seed=7)
    out, dlq = tmp_path / "out.jsonl", tmp_path / "dlq.jsonl"
    proc = run_cli("run", "--source", "http-poll-source", "-p", f"url={server.url}/items", "-p", "interval_seconds=0.02",
                   "-p", "max_polls=40", "-p", "max_retries=8", "-p", "backoff_initial=0.005", "-p", "backoff_max=0.05",
                   "-p", "params={limit: 20}",
                   "--sink", "file-sink", "-p", f"path={out}",
                   "--dead-letter", "dead-letter-sink", "-p", f"path={dlq}", timeout=120)
    assert proc.returncode == 0, proc.stderr
    ids = [r["id"] for r in read_jsonl(out)]
    assert ids == list(range(1, 301)), "every item exactly once, in cursor order"
    stats = server.stats()
    assert stats["failures"] > 0 and stats["malformed"] > 0
    assert re.search(r"HTTP (429|503); retry", proc.stderr)
    dead = read_jsonl(dlq) if dlq.exists() else []
    assert len(dead) == stats["malformed"]
    assert all(d["plugin"] == "http-poll-source" for d in dead)


def test_websocket_flash_disconnects_recover_without_gaps(tmp_path, mock_server):
    server = mock_server(ws_rate=1000, ws_drop_every=40, ws_malformed_rate=0.05, seed=3)
    out, dlq = tmp_path / "out.jsonl", tmp_path / "dlq.jsonl"
    proc = run_cli("run", "--source", "ws-sub-source", "-p", f"url={server.ws_url}", "-p", "topic=prices",
                   "-p", "max_messages=300", "-p", "backoff_initial=0.01", "-p", "backoff_max=0.1",
                   "--sink", "file-sink", "-p", f"path={out}",
                   "--dead-letter", "dead-letter-sink", "-p", f"path={dlq}", timeout=60)
    assert proc.returncode == 0, proc.stderr
    rows = read_jsonl(out)
    seqs = [r["seq"] for r in rows]
    assert len(rows) == 300 and seqs == sorted(set(seqs))
    assert all(r["topic"] == "prices" for r in rows), "re-subscribed after every reconnect"
    connections = int(re.search(r"ws-sub-source: (\d+) connection", proc.stderr).group(1))
    assert connections >= 6
    assert read_jsonl(dlq), "malformed frames are dead-lettered"


# --------------------------------------------------------------------------- signals


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT], ids=["SIGTERM", "SIGINT"])
def test_signal_mid_run_flushes_the_partial_batch(tmp_path, sig):
    out = tmp_path / "batches.jsonl"
    proc = spawn_cli("run", "--source", "synthetic-source", "-p", "count=null", "-p", "seed=9",
                     "--processor", "batch-aggregator", "-p", "batch_size=997", "-p", "window_seconds=30",
                     "-p", "fields=[id]",
                     "--sink", "file-sink", "-p", f"path={out}", "-p", "flush_interval=0.05",
                     "--dead-letter", "dead-letter-sink", "-p", f"path={tmp_path / 'dlq.jsonl'}")
    wait_for(lambda: out.exists() and out.stat().st_size > 0 and len(out.read_text().splitlines()) >= 3)
    proc.send_signal(sig)
    _, err = finish(proc)
    assert proc.returncode == 0, err
    batches = read_jsonl(out)
    total = sum(b["count"] for b in batches)
    max_id = max(b["stats"]["id"]["max"] for b in batches)
    assert total == max_id + 1, "no record lost or duplicated"
    assert batches[-1]["trigger"] == "flush" and batches[-1]["count"] < 997
    assert all(b["trigger"] == "size" for b in batches[:-1])
    summary = summary_from(err)
    assert summary["reason"] == f"signal:{sig.name}"
    assert summary["stages"]["synthetic-source"]["out"] == total


def test_second_signal_forces_exit_130(tmp_path):
    proc = spawn_cli("run", "--config", str(EXAMPLES / "slow-sink.yaml"), "--set", "sink.params.delay_ms=50",
                     "--set", f"dead_letter.params.path={tmp_path / 'dlq.jsonl'}")
    time.sleep(1.5)
    proc.send_signal(signal.SIGTERM)
    time.sleep(0.3)
    proc.send_signal(signal.SIGTERM)
    _, err = finish(proc, timeout=20)
    assert proc.returncode == 130, err
    assert "forcing exit" in err


def test_slow_sink_throttles_the_source(tmp_path):
    proc = spawn_cli("run", "--config", str(EXAMPLES / "slow-sink.yaml"), "--metrics-interval", "0.5",
                     "--set", f"dead_letter.params.path={tmp_path / 'dlq.jsonl'}")
    time.sleep(4)
    proc.send_signal(signal.SIGTERM)
    _, err = finish(proc)
    assert proc.returncode == 0, err
    metrics = [json.loads(line[line.index("{"):]) for line in err.splitlines() if '"event": "metrics"' in line]
    steady = [m for m in metrics if 1.0 <= m["uptime_s"] <= 3.5]  # warmed up, before SIGTERM starts the drain
    assert len(steady) >= 4
    # a snapshot may land between one stage's get() and the next put(): allow a slot or two
    assert all(min(m["queue_depths"]) >= 126 for m in steady), f"queues stay full: {[m['queue_depths'] for m in steady]}"
    for m in steady:
        assert m["source_rate"] <= m["sink_rate"] * 1.3 + 20, m
    assert max(m["rss_mb"] for m in steady) - min(m["rss_mb"] for m in steady) < 5
    summary = summary_from(err)
    assert summary["stages"]["synthetic-source"]["out"] == summary["stages"]["slow-sink"]["in"], "drained on SIGTERM"


# --------------------------------------------------------------------------- blind developer experience


@pytest.mark.parametrize("plugin_type", ["source", "processor", "sink"])
def test_blind_dx_scaffold_register_run_and_test(tmp_path, plugin_type):
    """Only the CLI and its printed hints: scaffold -> check -> list -> run -> pytest."""
    name = f"my-{plugin_type}"
    proc = run_cli("new-plugin", "--type", plugin_type, "--name", name, "--output", "plugins", cwd=tmp_path)
    assert proc.returncode == 0, proc.stderr
    hint = re.search(r"pipeline-cli (run --plugin-dir plugins .+)", proc.stdout).group(1)

    assert run_cli("plugins", "check", f"plugins/my_{plugin_type}", cwd=tmp_path).returncode == 0
    listed = run_cli("plugins", "list", "--plugin-dir", "plugins", cwd=tmp_path)
    assert re.search(rf"{name}\s+{plugin_type}\s+external", listed.stdout)

    ran = run_cli(*hint.split(), "--dead-letter", "stdout-sink", cwd=tmp_path)
    assert ran.returncode == 0, ran.stderr
    summary = summary_from(ran.stderr)
    assert summary["dead_letters"] == 0
    assert summary["stages"][name]["out" if plugin_type != "sink" else "in"] > 0

    tests = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", f"plugins/my_{plugin_type}"],
                           cwd=tmp_path, env=cli_env(), capture_output=True, text=True, timeout=120)
    assert tests.returncode == 0, tests.stdout + tests.stderr


def test_blind_dx_registration_paths(tmp_path):
    """plugin_paths (relative to the config file), --plugin-dir and $PIPELINE_PLUGIN_PATH all work."""
    assert run_cli("new-plugin", "--type", "processor", "--name", "tagger", "--output", "ext", cwd=tmp_path).returncode == 0
    conf_dir = tmp_path / "conf"
    conf_dir.mkdir()
    (conf_dir / "p.yaml").write_text(
        "plugin_paths: [../ext]\n"
        "source: {plugin: synthetic-source, params: {count: 3}}\n"
        "processors: [{plugin: tagger, params: {tag_field: tagged}}]\n"
        "sink: {plugin: stdout-sink}\n"
        "dead_letter: {plugin: stdout-sink}\n"
    )
    via_config = run_cli("run", "--config", "conf/p.yaml", cwd=tmp_path)
    assert via_config.returncode == 0, via_config.stderr
    assert [json.loads(line)["tagged"] for line in via_config.stdout.splitlines()] == [True] * 3

    flags = ["run", "--source", "synthetic-source", "-p", "count=2", "--processor", "tagger", "--sink", "stdout-sink",
             "--dead-letter", "stdout-sink"]
    assert run_cli(*flags, "--plugin-dir", "ext", cwd=tmp_path).returncode == 0
    via_env = run_cli(*flags, cwd=tmp_path, env=cli_env(PIPELINE_PLUGIN_PATH=str(tmp_path / "ext")))
    assert via_env.returncode == 0, via_env.stderr
    missing = run_cli(*flags, cwd=tmp_path)
    assert missing.returncode == 2 and "unknown plugin 'tagger'" in missing.stderr


def test_example_custom_plugins_run(tmp_path):
    proc = run_cli("run", "--config", str(EXAMPLES / "log-router.yaml"),
                   "--set", f"dead_letter.params.path={tmp_path / 'dlq.jsonl'}")
    assert proc.returncode == 0, proc.stderr
    assert [json.loads(line)["severity"] for line in proc.stdout.splitlines()] == ["warn", "alert", "alert"]
    assert len(read_jsonl(tmp_path / "dlq.jsonl")) == 2


def test_plugin_template_tests_are_collected_by_the_suite():
    """Built-in plugin tests run as part of `pytest` (testpaths include the plugin dirs)."""
    text = (ROOT / "pyproject.toml").read_text()
    assert "src/pipeline_engine/plugins" in text and "examples/plugins" in text
    assert Path(ROOT / "src/pipeline_engine/plugins/filter/test_plugin.py").exists()
