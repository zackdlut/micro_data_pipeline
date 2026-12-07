"""Tests for the field-mapper processor. Run: python -m pytest <this directory>"""

from pathlib import Path

import pytest

from pipeline_engine.kernel.errors import ConfigError
from pipeline_engine.testing import load_plugin, run_processor

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "field-mapper"


def test_rename_cast_drop_in_order():
    params = {"rename": {"amt": "amount", "user.name": "name"}, "cast": {"amount": "float", "n": "int"},
              "drop": ["secret"]}
    rec = {"amt": "42.5", "n": "7", "secret": "x", "user": {"name": "alice", "age": 3}}
    result = run_processor(Plugin, params, [rec])
    assert result.outputs == [{"amount": 42.5, "n": 7, "user": {"age": 3}, "name": "alice"}]
    assert rec == {"amt": "42.5", "n": "7", "secret": "x", "user": {"name": "alice", "age": 3}}


def test_failed_cast_is_dead_lettered_and_stream_continues():
    records = [{"amount": "1.5"}, {"amount": "abc"}, {"amount": {"nested": 1}}, {"amount": "2"}]
    result = run_processor(Plugin, {"cast": {"amount": "float"}}, records)
    assert result.outputs == [{"amount": 1.5}, {"amount": 2.0}]
    assert [d["record"] for d in result.dead_letters] == [{"amount": "abc"}, {"amount": {"nested": 1}}]
    assert result.dead_letters[0]["plugin"] == "field-mapper"
    assert "cannot be converted to float" in result.dead_letters[0]["error"]["message"]


@pytest.mark.parametrize(
    ("value", "strategy", "expected"),
    [("42", "strict", 42), (42.0, "strict", 42), ("42.5", "truncate", 42), ("42.5", "round", 43), (-2.5, "round", -3)],
)
def test_int_strategies(value, strategy, expected):
    result = run_processor(Plugin, {"cast": {"v": "int"}, "int_strategy": strategy}, [{"v": value}])
    assert result.outputs == [{"v": expected}]


def test_strict_int_rejects_fraction():
    result = run_processor(Plugin, {"cast": {"v": "int"}}, [{"v": "42.5"}])
    assert result.outputs == [] and len(result.dead_letters) == 1


def test_bool_and_str_casts():
    result = run_processor(Plugin, {"cast": {"a": "bool", "b": "bool", "c": "str", "d": "str"}},
                           [{"a": "Yes", "b": 0, "c": True, "d": [1, 2]}])
    assert result.outputs == [{"a": True, "b": False, "c": "true", "d": "[1, 2]"}]


def test_missing_and_null_policies():
    ok = run_processor(Plugin, {"cast": {"x": "int"}}, [{"y": 1}, {"x": None}])
    assert ok.outputs == [{"y": 1}, {"x": None}]
    strict = run_processor(Plugin, {"cast": {"x": "int"}, "on_missing": "error", "on_null": "error"},
                           [{"y": 1}, {"x": None}])
    assert strict.outputs == [] and len(strict.dead_letters) == 2


def test_requires_an_operation():
    with pytest.raises(ConfigError):
        run_processor(Plugin, {}, [])
