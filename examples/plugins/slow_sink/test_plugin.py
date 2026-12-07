"""Tests for the slow-sink sink. Run: python -m pytest <this directory>"""

import time
from pathlib import Path

from pipeline_engine.testing import load_plugin, run_sink

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "slow-sink"


def test_counts_every_record():
    result = run_sink(Plugin, {"delay_ms": 0}, [{"id": i} for i in range(50)])
    assert result.exit_code == 0
    assert result.plugin.count == 50
    assert result.dead_letters == []


def test_write_latency_throttles_the_pipeline():
    started = time.monotonic()
    result = run_sink(Plugin, {"delay_ms": 10}, [{"id": i} for i in range(20)])
    assert result.plugin.count == 20
    assert time.monotonic() - started >= 0.2


def test_every_spreads_the_delay():
    started = time.monotonic()
    result = run_sink(Plugin, {"delay_ms": 20, "every": 10}, [{"id": i} for i in range(50)])
    assert result.plugin.count == 50
    assert 0.1 <= time.monotonic() - started < 2
