"""Tests for the synthetic-source source. Run: python -m pytest <this directory>"""

import time
from pathlib import Path

from pipeline_engine.testing import load_plugin, run_source

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "synthetic-source"


def test_bounded_count_with_nested_fields():
    result = run_source(Plugin, {"count": 50, "seed": 1, "start_id": 10})
    assert result.exit_code == 0
    ids = [r["id"] for r in result.outputs]
    assert ids == list(range(10, 60))
    first = result.outputs[0]
    assert {"ts", "status", "amount", "user", "tags"} <= first.keys()
    assert "geo" in first["user"] and "country" in first["user"]["geo"]


def test_seed_makes_data_reproducible():
    a = run_source(Plugin, {"count": 20, "seed": 3}).outputs
    b = run_source(Plugin, {"count": 20, "seed": 3}).outputs
    assert [(r["amount"], r["status"]) for r in a] == [(r["amount"], r["status"]) for r in b]


def test_unbounded_stream_stops_on_request():
    result = run_source(Plugin, {"count": None}, limit=500)
    assert result.exit_code == 0
    assert len(result.outputs) >= 500
    assert [r["id"] for r in result.outputs] == list(range(len(result.outputs)))


def test_poison_ratio_injects_invalid_amounts():
    outputs = run_source(Plugin, {"count": 400, "seed": 5, "poison_ratio": 0.5}).outputs
    poisoned = [r for r in outputs if r.get("poison")]
    assert 100 < len(poisoned) < 300
    assert all(not isinstance(r["amount"], float) for r in poisoned)


def test_rate_limit():
    started = time.monotonic()
    run_source(Plugin, {"count": 30, "rate": 100})
    assert time.monotonic() - started >= 0.25
