"""Tests for the jsonl-source source. Run: python -m pytest <this directory>"""

from pathlib import Path

import pytest

from pipeline_engine.kernel.errors import ConfigError
from pipeline_engine.testing import load_plugin, run_source

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "jsonl-source"


def test_reads_objects_and_dead_letters_malformed_lines(tmp_path):
    src = tmp_path / "in.jsonl"
    src.write_bytes(
        b'{"a": 1}\n'
        b"{not json}\n"
        b"\n"
        b"[1, 2]\n"
        b'{"a": 2}\n'
        b"\xff\xfe garbage\n"
        b'{"a": 3}'
    )
    result = run_source(Plugin, {"path": str(src)})
    assert result.exit_code == 0
    assert result.outputs == [{"a": 1}, {"a": 2}, {"a": 3}]
    lines = [d["record"]["line_number"] for d in result.dead_letters]
    assert lines == [2, 4, 6]
    assert all(d["plugin"] == "jsonl-source" and d["stage"] == "source" for d in result.dead_letters)
    assert result.dead_letters[0]["record"]["raw"] == "{not json}"


def test_overlong_line_is_skipped_without_buffering(tmp_path):
    src = tmp_path / "in.jsonl"
    src.write_text('{"a": 1}\n{"big": "' + "x" * 5000 + '"}\n{"a": 2}\n')
    result = run_source(Plugin, {"path": str(src), "max_line_bytes": 100})
    assert result.outputs == [{"a": 1}, {"a": 2}]
    assert len(result.dead_letters) == 1
    assert "max_line_bytes" in result.dead_letters[0]["error"]["message"]


def test_missing_file_fails_at_startup(tmp_path):
    result = run_source(Plugin, {"path": str(tmp_path / "nope.jsonl")})
    assert result.exit_code == 2
    assert "not found" in (result.result.error or "")


def test_unknown_encoding_is_a_config_error():
    with pytest.raises(ConfigError):
        run_source(Plugin, {"encoding": "klingon"})
