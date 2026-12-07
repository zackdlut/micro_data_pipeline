"""Tests for the explode processor. Run: python -m pytest <this directory>"""

from pathlib import Path

from pipeline_engine.testing import load_plugin, run_processor

Plugin = load_plugin(Path(__file__).parent)


def test_plugin_id():
    assert Plugin.plugin_id == "explode"


def test_explodes_and_keeps_parent_fields():
    result = run_processor(Plugin, {"field": "tags"}, [{"user": "alice", "tags": ["a", "b"]}])
    assert result.outputs == [{"user": "alice", "tags": "a"}, {"user": "alice", "tags": "b"}]
    assert len({r.trace_id for r in result.records}) == 1


def test_as_and_index_field():
    result = run_processor(Plugin, {"field": "tags", "as": "tag", "index_field": "i"},
                           [{"user": "bob", "tags": ["x", "y", "z"]}])
    assert result.outputs == [
        {"user": "bob", "tag": "x", "i": 0},
        {"user": "bob", "tag": "y", "i": 1},
        {"user": "bob", "tag": "z", "i": 2},
    ]


def test_nested_path():
    rec = {"order": {"id": 9, "items": [{"sku": 1}, {"sku": 2}]}}
    result = run_processor(Plugin, {"field": "order.items"}, [rec])
    assert result.outputs == [{"order": {"id": 9, "items": {"sku": 1}}}, {"order": {"id": 9, "items": {"sku": 2}}}]
    assert rec["order"]["items"] == [{"sku": 1}, {"sku": 2}]


def test_empty_lists():
    assert run_processor(Plugin, {"field": "tags"}, [{"tags": []}]).outputs == []
    assert run_processor(Plugin, {"field": "tags", "keep_empty": True}, [{"u": 1, "tags": []}]).outputs == [
        {"u": 1, "tags": None}
    ]


def test_non_list_policies():
    records = [{"id": 1, "tags": "oops"}, {"id": 2}, {"id": 3, "tags": [1]}]
    err = run_processor(Plugin, {"field": "tags"}, records)
    assert err.outputs == [{"id": 3, "tags": 1}]
    assert [d["record"]["id"] for d in err.dead_letters] == [1, 2]
    passthrough = run_processor(Plugin, {"field": "tags", "on_non_list": "passthrough"}, records)
    assert [r["id"] for r in passthrough.outputs] == [1, 2, 3]
    dropped = run_processor(Plugin, {"field": "tags", "on_non_list": "drop"}, records)
    assert dropped.outputs == [{"id": 3, "tags": 1}] and dropped.dead_letters == []


def test_large_fan_out_under_small_queues():
    result = run_processor(Plugin, {"field": "xs"}, [{"xs": list(range(10_000))}], queue_size=4)
    assert [r["xs"] for r in result.outputs] == list(range(10_000))
