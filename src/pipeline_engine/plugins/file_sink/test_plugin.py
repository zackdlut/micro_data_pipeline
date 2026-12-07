"""Tests for the file-sink sink. Run: python -m pytest <this directory>"""

import json
from pathlib import Path

from pipeline_engine.testing import load_plugin, run_sink

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "file-sink"


def read_lines(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


def test_writes_all_records_and_closes(tmp_path):
    out = tmp_path / "nested" / "out.jsonl"
    records = [{"i": i, "s": "数据"} for i in range(5000)]
    result = run_sink(Plugin, {"path": str(out), "buffer_size": 1024}, records)
    assert result.exit_code == 0
    assert read_lines(out) == records
    assert result.plugin._fh.closed


def test_append_mode(tmp_path):
    out = tmp_path / "out.jsonl"
    run_sink(Plugin, {"path": str(out)}, [{"i": 1}])
    run_sink(Plugin, {"path": str(out), "mode": "append"}, [{"i": 2}])
    assert read_lines(out) == [{"i": 1}, {"i": 2}]
    run_sink(Plugin, {"path": str(out)}, [{"i": 3}])
    assert read_lines(out) == [{"i": 3}]


def test_unwritable_path_fails_at_startup(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    result = run_sink(Plugin, {"path": str(blocker / "out.jsonl")}, [{"i": 1}])
    assert result.exit_code == 2
