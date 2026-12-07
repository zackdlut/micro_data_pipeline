"""Config parsing, format equivalence and fail-fast validation."""

from __future__ import annotations

import pytest

from pipeline_engine.cli.loader import PluginFlag, build_spec, load_config_file
from pipeline_engine.kernel.config import parse_dotted_path, parse_spec, set_by_path
from pipeline_engine.kernel.errors import ConfigError
from tests.support import EXAMPLES, builtin_registry, definition

MINIMAL = {"source": {"plugin": "synthetic-source"}, "sink": {"plugin": "stdout-sink"}}


def errors_of(raw: dict) -> list[str]:
    with pytest.raises(ConfigError) as info:
        definition(raw)
    return info.value.errors


def test_yaml_json_toml_parse_to_the_same_spec():
    specs = [parse_spec(load_config_file(EXAMPLES / f"quickstart.{ext}")).model_dump() for ext in ("yaml", "json", "toml")]
    assert specs[0] == specs[1] == specs[2]
    assert [p["plugin"] for p in specs[0]["processors"]] == ["field-mapper", "filter", "explode"]


def test_format_detection_and_parse_errors(tmp_path):
    bad_yaml = tmp_path / "p.yaml"
    bad_yaml.write_text("source: [unclosed")
    with pytest.raises(ConfigError, match="invalid YAML"):
        load_config_file(bad_yaml)
    unknown = tmp_path / "p.ini"
    unknown.write_text("x=1")
    with pytest.raises(ConfigError, match="cannot infer the config format"):
        load_config_file(unknown)
    yml = tmp_path / "p.yml"
    yml.write_text("source: {plugin: synthetic-source}\nsink: {plugin: stdout-sink}\n")
    assert load_config_file(yml)["source"] == {"plugin": "synthetic-source"}
    with pytest.raises(ConfigError, match="not found"):
        load_config_file(tmp_path / "missing.yaml")
    top_list = tmp_path / "list.json"
    top_list.write_text("[1, 2]")
    with pytest.raises(ConfigError, match="top level must be a mapping"):
        load_config_file(top_list)


def test_explicit_format_overrides_extension(tmp_path):
    path = tmp_path / "pipeline.conf"
    path.write_text('{"source": {"plugin": "synthetic-source"}, "sink": {"plugin": "stdout-sink"}}')
    assert load_config_file(path, "json")["sink"] == {"plugin": "stdout-sink"}


def test_all_problems_are_reported_at_once():
    errs = errors_of({
        "source": {"plugin": "jsonl-sourse", "params": {}},
        "processors": [
            {"plugin": "filter", "params": {"expr": "amount >"}},
            {"plugin": "field-mapper", "params": {"cast": {"amount": "decimal"}, "colour": 1}},
            {"plugin": "stdout-sink"},
        ],
        "sink": {"plugin": "file-sink", "params": {}},
    })
    text = "\n".join(errs)
    assert len(errs) >= 5, text
    assert "source.plugin: unknown plugin 'jsonl-sourse' (did you mean 'jsonl-source'?)" in text
    assert "processors[0] (filter).params.expr" in text
    assert "processors[1] (field-mapper).params.colour: unknown key (allowed: rename, cast, drop" in text
    assert "processors[1] (field-mapper).params.cast.amount" in text
    assert "processors[2].plugin: 'stdout-sink' is a sink plugin, but this slot expects a processor" in text
    assert "sink (file-sink).params.path: required key is missing" in text


def test_unknown_top_level_and_engine_keys():
    with pytest.raises(ConfigError) as info:
        parse_spec({**MINIMAL, "sinks": [], "engine": {"queue_size": 0, "workers": 4}})
    text = "\n".join(info.value.errors)
    assert "sinks: unknown key" in text
    assert "engine.workers: unknown key" in text
    assert "engine.queue_size" in text


def test_missing_required_slots():
    with pytest.raises(ConfigError) as info:
        parse_spec({"processors": []})
    assert {"source: required key is missing", "sink: required key is missing"} <= set(info.value.errors)


def test_instance_names_default_and_must_be_unique():
    d = definition({
        "source": {"plugin": "synthetic-source"},
        "processors": [{"plugin": "filter", "params": {"expr": "true"}},
                       {"plugin": "filter", "params": {"expr": "false"}},
                       {"plugin": "explode", "params": {"field": "tags"}}],
        "sink": {"plugin": "stdout-sink"},
        "dead_letter": {"plugin": "stdout-sink"},
    })
    assert [s.info.name for s in d.slots()] == ["synthetic-source", "filter#0", "filter#1", "explode", "stdout-sink",
                                                "stdout-sink#dlq"]
    errs = errors_of({
        "source": {"plugin": "synthetic-source", "name": "x"},
        "processors": [{"plugin": "filter", "name": "x", "params": {"expr": "true"}}],
        "sink": {"plugin": "stdout-sink"},
    })
    assert errs == ["processors[0].name: instance name 'x' is already used by source"]


def test_dotted_override_paths():
    assert parse_dotted_path("processors[0].params.expr") == ["processors", 0, "params", "expr"]
    raw = {"processors": [{"plugin": "filter", "params": {"expr": "a"}}]}
    set_by_path(raw, "processors[0].params.expr", "b > 1")
    set_by_path(raw, "processors[1].plugin", "explode")
    set_by_path(raw, "engine.queue_size", 8)
    assert raw == {"processors": [{"plugin": "filter", "params": {"expr": "b > 1"}}, {"plugin": "explode"}],
                   "engine": {"queue_size": 8}}
    with pytest.raises(ConfigError, match="out of range"):
        set_by_path(raw, "processors[5].plugin", "x")
    with pytest.raises(ConfigError, match="invalid override path"):
        parse_dotted_path("[0].x")


def test_build_spec_merges_file_flags_and_overrides(tmp_path):
    cfg = tmp_path / "p.yaml"
    cfg.write_text("plugin_paths: [plugins]\nsource: {plugin: synthetic-source, params: {count: 5}}\n"
                   "processors: [{plugin: filter, params: {expr: 'true'}}]\nsink: {plugin: stdout-sink}\n")
    loaded = build_spec(
        config=str(cfg),
        plugin_flags=[PluginFlag("processor", "explode", {"field": "tags"})],
        overrides=["source.params.count=7", "engine.queue_size=4"],
        engine_overrides={"metrics_interval": 1.5, "log_level": None},
    )
    spec = loaded.spec
    assert spec.source.params == {"count": 7}
    assert [p.plugin for p in spec.processors] == ["explode"], "--processor replaces the processor list"
    assert spec.engine.queue_size == 4 and spec.engine.metrics_interval == 1.5
    assert spec.dead_letter is not None and spec.dead_letter.plugin == "dead-letter-sink"
    assert loaded.plugin_paths[0] == (tmp_path / "plugins").resolve(), "plugin_paths are relative to the config file"


def test_build_spec_without_config_requires_plugins():
    with pytest.raises(ConfigError, match="nothing to run"):
        build_spec(config=None)


def test_valid_examples_build():
    registry = builtin_registry()
    for name in ("quickstart.yaml", "stress-1m.yaml", "aggregate-forever.yaml", "http-poll.yaml", "ws-sub.yaml"):
        d = definition(load_config_file(EXAMPLES / name), registry)
        assert d.source.info.stage == "source"
