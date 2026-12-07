"""Tests for the regex-router processor. Run: python -m pytest <this directory>"""

from pathlib import Path

import pytest

from pipeline_engine.testing import ConfigError, load_plugin, make_config, run_processor

Plugin = load_plugin(Path(__file__).parent)

ROUTES = {"error": r"\b(ERROR|FATAL)\b", "warn": r"\bWARN(ING)?\b", "info": r"\bINFO\b"}

LINES = [
    {"msg": "2026-12-07 INFO service started"},
    {"msg": "2026-12-07 ERROR disk full"},
    {"msg": "2026-12-07 WARNING slow query"},
    {"msg": "something else"},
]


def test_plugin_id():
    assert Plugin.plugin_id == "regex-router"


def test_first_matching_route_wins():
    result = run_processor(Plugin, {"field": "msg", "routes": {"any": ".", **ROUTES}}, LINES[:2])
    assert [r["route"] for r in result.outputs] == ["any", "any"]


def test_routes_and_default():
    result = run_processor(Plugin, {"field": "msg", "routes": ROUTES}, LINES)
    assert [r["route"] for r in result.outputs] == ["info", "error", "warn", "unmatched"]
    assert result.outputs[0]["msg"] == LINES[0]["msg"]
    assert "route" not in LINES[0], "input records must not be mutated"


def test_unmatched_drop_and_error():
    dropped = run_processor(Plugin, {"field": "msg", "routes": ROUTES, "on_unmatched": "drop"}, LINES)
    assert len(dropped.outputs) == 3
    failed = run_processor(Plugin, {"field": "msg", "routes": ROUTES, "on_unmatched": "error"}, LINES)
    assert len(failed.outputs) == 3
    assert [d["record"] for d in failed.dead_letters] == [LINES[3]]


def test_named_groups_and_nested_paths():
    params = {
        "field": "http.path",
        "routes": {"user": r"^/users/(?P<user_id>\d+)$", "health": "^/health"},
        "target": "meta.route",
        "groups_field": "meta.params",
    }
    result = run_processor(Plugin, params, [{"http": {"path": "/users/42"}}, {"http": {"path": "/health"}}])
    assert result.outputs[0]["meta"] == {"route": "user", "params": {"user_id": "42"}}
    assert result.outputs[1]["meta"] == {"route": "health", "params": {}}


def test_ignore_case():
    result = run_processor(Plugin, {"field": "msg", "routes": {"error": "error"}, "ignore_case": True},
                           [{"msg": "ERROR"}])
    assert result.outputs[0]["route"] == "error"


def test_bad_records_are_dead_lettered_not_fatal():
    result = run_processor(Plugin, {"field": "msg", "routes": ROUTES}, [{"msg": 42}, {"other": 1}, LINES[1]])
    assert result.exit_code == 0
    assert [r["route"] for r in result.outputs] == ["error"]
    messages = [d["error"]["message"] for d in result.dead_letters]
    assert "must be a string" in messages[0] and "is missing" in messages[1]
    assert all(d["plugin"] == "regex-router" for d in result.dead_letters)


def test_invalid_regex_fails_at_validation_time():
    with pytest.raises(ConfigError, match="invalid regex"):
        make_config(Plugin, {"field": "msg", "routes": {"bad": "(unclosed"}})
