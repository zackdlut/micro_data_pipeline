"""Tests for the filter processor. Run: python -m pytest <this directory>"""

from pathlib import Path

import pytest

from pipeline_engine.kernel.errors import ConfigError
from pipeline_engine.testing import load_plugin, run_processor

Plugin = load_plugin(Path(__file__).parent)

RECORDS = [
    {"id": 1, "status": "active", "amount": 150, "user": {"tier": "gold"}, "tags": ["a", "b"]},
    {"id": 2, "status": "inactive", "amount": 500, "user": {"tier": "free"}, "tags": []},
    {"id": 3, "status": "active", "amount": 50, "user": {"tier": "silver"}},
    {"id": 4, "status": "active", "amount": 101.5, "email": "bob@example.com", "odd-key": 7},
]


def ids(expr, records=RECORDS, **params):
    result = run_processor(Plugin, {"expr": expr, **params}, records)
    return [r["id"] for r in result.outputs], result


def test_plugin_id():
    assert Plugin.plugin_id == "filter"


@pytest.mark.parametrize(
    ("expr", "expected"),
    [
        ('status == "active" and amount > 100', [1, 4]),
        ("amount > 100 or user.tier == 'silver'", [1, 2, 3, 4]),
        ('user.tier in ["gold", "silver"]', [1, 3]),
        ("not exists('user')", [4]),
        ("len(tags) >= 2", [1]),
        ("tags[0] == 'a'", [1]),
        ('matches(email, "@example\\\\.com$")', [4]),
        ('field("odd-key") == 7', [4]),
        ("missing_field > 1", []),
        ("missing_field is null and id < 3", [1, 2]),
        ("amount * 2 >= 300 and amount // 100 == 1", [1]),
        ("upper(status) == 'ACTIVE' and 100 < amount < 200", [1, 4]),
        ("coalesce(email, 'none') != 'none'", [4]),
    ],
)
def test_expressions(expr, expected):
    assert ids(expr)[0] == expected


def test_negate():
    assert ids('status == "active"', negate=True)[0] == [2]


def test_type_mismatch_is_dead_lettered_not_dropped():
    kept, result = ids("amount > 100", [{"id": 1, "amount": 200}, {"id": 2, "amount": "lots"}, {"id": 3, "amount": 300}])
    assert kept == [1, 3]
    assert len(result.dead_letters) == 1
    assert result.dead_letters[0]["record"] == {"id": 2, "amount": "lots"}
    assert "cannot compare" in result.dead_letters[0]["error"]["message"]


@pytest.mark.parametrize(
    "expr",
    ["amount >", "__import__('os').system('id')", "lambda: 1", "status.lower() == 'a'", "nope(x)",
     "matches(x, '(')", "x ** 2 > 1", ""],
)
def test_invalid_expressions_fail_fast(expr):
    with pytest.raises(ConfigError):
        run_processor(Plugin, {"expr": expr}, [])
