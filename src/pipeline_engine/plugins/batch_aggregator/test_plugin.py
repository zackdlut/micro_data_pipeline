"""Tests for the batch-aggregator processor. Run: python -m pytest <this directory>"""

import asyncio
from pathlib import Path

from pipeline_engine.testing import load_plugin, run_processor

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "batch-aggregator"


def test_full_batches_and_flushed_remainder():
    records = [{"amount": i} for i in range(1, 11)]
    result = run_processor(Plugin, {"batch_size": 4, "fields": ["amount"]}, records)
    assert [(b["count"], b["trigger"]) for b in result.outputs] == [(4, "size"), (4, "size"), (2, "flush")]
    first, _, last = result.outputs
    assert first["stats"]["amount"] == {"count": 4, "sum": 10, "min": 1, "max": 4, "avg": 2.5}
    assert last["stats"]["amount"] == {"count": 2, "sum": 19, "min": 9, "max": 10, "avg": 9.5}
    assert [b["batch_id"] for b in result.outputs] == [0, 1, 2]


def test_poison_record_does_not_corrupt_the_batch():
    records = [{"amount": 1}, {"amount": "NaN?"}, {"amount": 2}, {"amount": True}, {"other": 1}]
    result = run_processor(Plugin, {"batch_size": 10, "fields": ["amount"]}, records)
    assert [d["record"] for d in result.dead_letters] == [{"amount": "NaN?"}, {"amount": True}]
    (summary,) = result.outputs
    assert summary["count"] == 3
    assert summary["stats"]["amount"] == {"count": 2, "sum": 3, "min": 1, "max": 2, "avg": 1.5}


def test_skip_invalid():
    result = run_processor(Plugin, {"batch_size": 10, "fields": ["amount"], "skip_invalid": True},
                           [{"amount": 1}, {"amount": "x"}])
    assert result.dead_letters == []
    assert result.outputs[0]["count"] == 2 and result.outputs[0]["stats"]["amount"]["count"] == 1


def test_time_window_emits_without_new_records():
    async def trickle():
        for i in range(3):
            yield {"amount": i}
        await asyncio.sleep(0.4)  # idle: the window must close on its own
        yield {"amount": 100}

    result = run_processor(Plugin, {"batch_size": 1000, "window_seconds": 0.1, "fields": ["amount"]}, trickle())
    assert [(b["count"], b["trigger"]) for b in result.outputs] == [(3, "timeout"), (1, "flush")]
