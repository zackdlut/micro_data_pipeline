"""Tests for the dead-letter-sink sink. Run: python -m pytest <this directory>"""

import json
from pathlib import Path

from pipeline_engine.kernel.context import StageInfo
from pipeline_engine.kernel.deadletter import build_envelope
from pipeline_engine.sdk import Record, RecordError
from pipeline_engine.testing import load_plugin, run_sink

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "dead-letter-sink"


def envelope(error, data):
    try:
        raise error
    except Exception as exc:
        return build_envelope(StageInfo("processors[0]", "norm", "field-mapper"), exc, record=Record(data))


def test_writes_structured_envelopes(tmp_path):
    out = tmp_path / "dlq.jsonl"
    result = run_sink(Plugin, {"path": str(out)}, [envelope(RecordError("bad cast"), {"amount": "x"}),
                                                   envelope(ValueError("boom"), {"id": 2})])
    assert result.exit_code == 0
    rows = [json.loads(line) for line in out.read_text().splitlines()]
    assert [r["plugin"] for r in rows] == ["field-mapper", "field-mapper"]
    assert rows[0]["plugin_name"] == "norm" and rows[0]["stage"] == "processors[0]"
    assert rows[0]["error"] == {"type": "RecordError", "message": "bad cast"}
    assert rows[0]["record"] == {"amount": "x"}
    assert rows[0]["timestamp"].endswith("Z") and rows[0]["meta"]["trace_id"]
    assert "traceback" not in rows[1]["error"]


def test_include_traceback(tmp_path):
    out = tmp_path / "dlq.jsonl"
    run_sink(Plugin, {"path": str(out), "include_traceback": True}, [envelope(ValueError("boom"), {"id": 2})])
    row = json.loads(out.read_text())
    assert "ValueError: boom" in row["error"]["traceback"]


def test_plain_records_are_wrapped(tmp_path):
    out = tmp_path / "dlq.jsonl"
    run_sink(Plugin, {"path": str(out)}, [{"just": "data"}])
    row = json.loads(out.read_text())
    assert row["record"] == {"just": "data"} and row["error"] is None
