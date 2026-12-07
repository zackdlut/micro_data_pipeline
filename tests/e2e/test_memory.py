"""1,000,000 records under a flat memory profile (run with `make test-all` or `-m slow`)."""

from __future__ import annotations

import statistics
import time
from pathlib import Path

import pytest

from tests.support import EXAMPLES, read_jsonl, spawn_cli, summary_from

LIMIT_MB = 128


def rss_mb(pid: int) -> tuple[float, float] | None:
    """(VmRSS, VmHWM) of a live process in MB."""
    try:
        text = Path(f"/proc/{pid}/status").read_text()
    except (FileNotFoundError, ProcessLookupError):
        return None
    values = {}
    for line in text.splitlines():
        key, _, rest = line.partition(":")
        if key in ("VmRSS", "VmHWM"):
            values[key] = int(rest.split()[0]) / 1024
    if "VmRSS" not in values:
        return None
    return values["VmRSS"], values.get("VmHWM", values["VmRSS"])


@pytest.mark.slow
@pytest.mark.timeout(600)
@pytest.mark.skipif(not Path("/proc/self/status").exists(), reason="needs /proc")
def test_one_million_records_with_bounded_memory(tmp_path):
    out, dlq = tmp_path / "out.jsonl", tmp_path / "dlq.jsonl"
    proc = spawn_cli("run", "--config", str(EXAMPLES / "stress-1m.yaml"),
                     "--set", "source.params.payload_bytes=128", "--metrics-interval", "0",
                     "--set", f"sink.params.path={out}", "--set", f"dead_letter.params.path={dlq}")
    samples: list[float] = []
    hwm = 0.0
    while proc.poll() is None:
        m = rss_mb(proc.pid)
        if m is not None:
            samples.append(m[0])
            hwm = max(hwm, m[1])
        time.sleep(0.1)
    _, err = proc.communicate()
    assert proc.returncode == 0, err[-3000:]

    summary = summary_from(err)
    stages = summary["stages"]
    assert stages["synthetic-source"]["out"] == 1_000_000
    peak = max(hwm, summary["peak_rss_mb"])
    assert peak < LIMIT_MB * 0.75, f"peak RSS {peak:.1f} MB"

    steady = samples[len(samples) // 10:]
    assert len(steady) >= 20, "run too short to judge the memory trend"
    half = len(steady) // 2
    first, second = statistics.mean(steady[:half]), statistics.mean(steady[half:])
    assert second - first < 8, f"RSS grows over time: {first:.1f} MB -> {second:.1f} MB"

    batches = read_jsonl(out)
    assert sum(b["count"] for b in batches) == stages["filter"]["out"] == stages["batch-aggregator"]["in"]
    assert batches[-1]["trigger"] == "flush" or batches[-1]["count"] == 1000
    assert len(read_jsonl(dlq)) == summary["dead_letters"] == stages["field-mapper"]["dead_lettered"] > 0
