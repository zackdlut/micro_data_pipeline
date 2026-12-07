"""Tests for the stdout-sink sink. Run: python -m pytest <this directory>"""

import json
from pathlib import Path

from pipeline_engine.testing import load_plugin, run_sink

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "stdout-sink"


def test_prints_json_lines(capsys):
    result = run_sink(Plugin, {}, [{"a": 1, "s": "é"}, {"b": [1, 2]}])
    assert result.exit_code == 0
    lines = capsys.readouterr().out.splitlines()
    assert [json.loads(line) for line in lines] == [{"a": 1, "s": "é"}, {"b": [1, 2]}]
    assert result.plugin.count == 2


def test_include_meta(capsys):
    run_sink(Plugin, {"include_meta": True, "flush_interval": 0}, [{"a": 1}])
    out = json.loads(capsys.readouterr().out)
    assert out["a"] == 1 and set(out["_meta"]) == {"trace_id", "ingested_at", "source"}


def test_closed_stdout_stops_gracefully(monkeypatch):
    class Closed:
        def write(self, _):
            raise BrokenPipeError(32, "Broken pipe")

        def flush(self):
            pass

    monkeypatch.setattr("sys.stdout", Closed())
    result = run_sink(Plugin, {}, [{"a": 1}, {"a": 2}])
    assert result.exit_code == 1
    assert [d["record"] for d in result.dead_letters] == [{"a": 1}, {"a": 2}]
