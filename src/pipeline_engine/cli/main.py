"""``pipeline-cli`` entry point."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

import pipeline_engine.plugins as builtin_plugins
from pipeline_engine import __version__
from pipeline_engine.kernel.config import set_by_path
from pipeline_engine.kernel.errors import ConfigError
from pipeline_engine.kernel.registry import PluginRegistry, check_plugin_layout
from pipeline_engine.kernel.runtime import EXIT_STARTUP_ERROR, Pipeline
from pipeline_engine.kernel.validation import build_definition, suggest

from .loader import PluginFlag, build_spec, load_config_file, split_assignment
from .scaffold import PLUGIN_TYPES, scaffold_plugin

BUILTIN_DIR = Path(builtin_plugins.__file__).resolve().parent

MAIN_DESCRIPTION = """\
Microkernel streaming data pipeline engine.

A pipeline is  source -> processor_1 -> ... -> processor_k -> sink  (+ a dead-letter sink).
Every stage is a plugin; built-in and custom plugins share the same contract.
"""

MAIN_EPILOG = """\
getting started:
  pipeline-cli plugins list                         show available plugins
  pipeline-cli plugins describe jsonl-source        show a plugin's parameters
  pipeline-cli run --config examples/quickstart.yaml
  pipeline-cli new-plugin --type processor --name regex-router --output ./plugins/

Run `pipeline-cli <command> --help` for details on each command.
"""

RUN_EPILOG = """\
examples:
  pipeline-cli run --config pipeline.yaml
  pipeline-cli run --config pipeline.yaml --set source.params.count=1000000 --metrics-interval 2
  pipeline-cli run --source synthetic-source -p count=20 \\
                   --processor filter -p 'expr=amount > 100' \\
                   --processor field-mapper -p drop=[tags] \\
                   --sink stdout-sink
  pipeline-cli run --config pipeline.yaml --plugin-dir ./plugins     # use custom plugins

config file (YAML/JSON/TOML, chosen by extension):
  version: 1
  plugin_paths: [./plugins]            # optional, relative to the config file
  engine: {queue_size: 128, metrics_interval: 0, shutdown_timeout: null, log_level: info}
  source:      {plugin: jsonl-source, params: {path: in.jsonl}}
  processors:  [{plugin: filter, params: {expr: 'status == "active"'}}]
  sink:        {plugin: file-sink, params: {path: out.jsonl}}
  dead_letter: {plugin: dead-letter-sink, params: {path: dlq.jsonl}}

-p/--param KEY=VALUE applies to the plugin flag right before it; VALUE is parsed as YAML
(10 -> int, [a,b] -> list, {a: 1} -> mapping). Nested keys use dots: -p cast.amount=float.
--set PATH=VALUE overrides any config value, e.g. --set 'processors[0].params.expr=x > 1'.
Without a dead_letter section, dead letters go to ./dead_letter.jsonl.

signals and exit codes:
  SIGINT/SIGTERM -> graceful stop: source stops, in-flight records drain, processors flush,
  sinks flush and close. A second signal forces exit.
  0 = success (EOF or graceful signal stop)   1 = runtime error   2 = invalid config / startup failure
  130 = forced exit (second signal)
"""

NEW_PLUGIN_EPILOG = """\
examples:
  pipeline-cli new-plugin --type processor --name regex-router --output ./plugins/
  pipeline-cli new-plugin --type source --name kafka-source
  pipeline-cli new-plugin --type sink --name s3-sink --output ./plugins/

Generates <output>/<name_with_underscores>/ containing:
  __init__.py      package marker re-exporting the plugin class
  plugin.py        Config model + every lifecycle hook; fill in the TODOs
  README.md        parameter table and usage example
  test_plugin.py   pytest tests using pipeline_engine.testing
The generated plugin runs as-is. Register it with --plugin-dir <output> or
plugin_paths: [<output>] in the pipeline config.
"""


# --------------------------------------------------------------------------- helpers


class _PluginFlagAction(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):  # type: ignore[override]
        flags = list(getattr(namespace, "plugin_flags", None) or [])
        flags.append(PluginFlag(self.const, str(values)))
        namespace.plugin_flags = flags


class _ParamAction(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):  # type: ignore[override]
        flags = getattr(namespace, "plugin_flags", None)
        if not flags:
            parser.error("-p/--param must follow --source, --processor, --sink or --dead-letter")
        try:
            key, value = split_assignment(str(values), "-p/--param")
            set_by_path(flags[-1].params, key, value)
        except ConfigError as exc:
            parser.error(exc.render())


def _configure_logging(level: str) -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s", "%H:%M:%S"))
    root = logging.getLogger("pipeline")
    root.handlers[:] = [handler]
    root.setLevel(level.upper())
    root.propagate = False


def _discover(external: list[Path]) -> PluginRegistry:
    return PluginRegistry.discover([BUILTIN_DIR], external)


def _external_paths(args: argparse.Namespace) -> list[Path]:
    paths: list[Path] = []
    config = getattr(args, "config", None)
    if config:
        cfg_path = Path(config)
        raw = load_config_file(cfg_path, getattr(args, "format", None))
        paths += [(cfg_path.parent / p).resolve() for p in raw.get("plugin_paths") or []]
    paths += [Path(p).resolve() for p in getattr(args, "plugin_dir", None) or []]
    env = os.environ.get("PIPELINE_PLUGIN_PATH", "")
    paths += [Path(p).resolve() for p in env.split(os.pathsep) if p.strip()]
    return paths


def _display_path(path: Path) -> str:
    rel = os.path.relpath(path.resolve())
    return str(path.resolve()) if rel.startswith("..") else rel


def _error(exc: ConfigError) -> int:
    print(f"error: {exc.render()}", file=sys.stderr)
    return EXIT_STARTUP_ERROR


def _load_definition(args: argparse.Namespace):
    engine = {
        "queue_size": getattr(args, "queue_size", None),
        "metrics_interval": getattr(args, "metrics_interval", None),
        "shutdown_timeout": getattr(args, "shutdown_timeout", None),
        "log_level": getattr(args, "log_level", None),
    }
    loaded = build_spec(
        config=args.config,
        config_format=args.format,
        plugin_flags=getattr(args, "plugin_flags", None),
        overrides=args.set,
        engine_overrides=engine,
        plugin_dirs=args.plugin_dir,
    )
    registry = _discover(loaded.plugin_paths)
    return loaded, build_definition(loaded.spec, registry)


# --------------------------------------------------------------------------- commands


def cmd_run(args: argparse.Namespace) -> int:
    try:
        loaded, definition = _load_definition(args)
    except ConfigError as exc:
        return _error(exc)
    _configure_logging(loaded.spec.engine.log_level)
    result = asyncio.run(Pipeline(definition).run())
    if result.exit_code == EXIT_STARTUP_ERROR:
        print(f"error: pipeline startup failed: {result.error}", file=sys.stderr)
    return result.exit_code


def cmd_validate(args: argparse.Namespace) -> int:
    try:
        _, definition = _load_definition(args)
    except ConfigError as exc:
        return _error(exc)
    print(f"OK: {definition.describe()}")
    for slot in definition.slots():
        params = slot.config.model_dump(mode="json", by_alias=True)
        print(f"  {slot.info.stage:<15} {slot.info.plugin_id:<20} {json.dumps(params, ensure_ascii=False)}")
    return 0


def cmd_new_plugin(args: argparse.Namespace) -> int:
    try:
        res = scaffold_plugin(args.type, args.name, Path(args.output), force=args.force, class_name=args.class_name)
    except ConfigError as exc:
        return _error(exc)
    if res.directory.resolve().parent != BUILTIN_DIR:
        try:
            if _discover([]).get(res.plugin_id):
                print(f"warning: '{res.plugin_id}' is also the id of a built-in plugin; rename it before registering",
                      file=sys.stderr)
        except ConfigError:
            pass
    rel_dir = _display_path(res.directory)
    rel_out = _display_path(Path(args.output))
    slot_snippet = {
        "source": f"source:\n    plugin: {res.plugin_id}\n    params: {{}}\n  sink:\n    plugin: stdout-sink",
        "processor": (f"source:\n    plugin: synthetic-source\n    params: {{count: 5}}\n  processors:\n"
                      f"    - plugin: {res.plugin_id}\n      params: {{}}\n  sink:\n    plugin: stdout-sink"),
        "sink": (f"source:\n    plugin: synthetic-source\n    params: {{count: 5}}\n  sink:\n"
                 f"    plugin: {res.plugin_id}\n    params: {{}}"),
    }[res.plugin_type]
    cli_example = {
        "source": f"--source {res.plugin_id} --sink stdout-sink",
        "processor": f"--source synthetic-source -p count=5 --processor {res.plugin_id} --sink stdout-sink",
        "sink": f"--source synthetic-source -p count=5 --sink {res.plugin_id}",
    }[res.plugin_type]
    print(f"Created {res.plugin_type} plugin '{res.plugin_id}' (class {res.class_name}) in {rel_dir}/")
    for path in res.files:
        note = "   <- implement your logic here (search for TODO)" if path.name == "plugin.py" else ""
        print(f"  {_display_path(path)}{note}")
    print(f"""
Next steps:
  1. Edit {rel_dir}/plugin.py (Config fields + the lifecycle hooks marked TODO).
  2. Check the contract:   pipeline-cli plugins check {rel_dir}
  3. Run its tests:        python -m pytest {rel_dir}
  4. See it registered:    pipeline-cli plugins list --plugin-dir {rel_out}
  5. Run it:               pipeline-cli run --plugin-dir {rel_out} {cli_example}
     or in a config file (paths relative to the config file):
  plugin_paths: ["{rel_out}"]
  {slot_snippet}""")
    return 0


def _type_label(prop: dict[str, Any]) -> str:
    if "enum" in prop:
        return " | ".join(json.dumps(v) for v in prop["enum"])
    if "const" in prop:
        return json.dumps(prop["const"])
    if "anyOf" in prop:
        return " | ".join(_type_label(p) for p in prop["anyOf"])
    if "$ref" in prop:
        return prop["$ref"].rsplit("/", 1)[-1]
    t = prop.get("type", "any")
    if t == "array" and "items" in prop:
        return f"list[{_type_label(prop['items'])}]"
    if t == "object" and isinstance(prop.get("additionalProperties"), dict):
        return f"map[str, {_type_label(prop['additionalProperties'])}]"
    return str(t)


def cmd_plugins_list(args: argparse.Namespace) -> int:
    try:
        registry = _discover(_external_paths(args))
    except ConfigError as exc:
        return _error(exc)
    entries = registry.entries()
    if args.json:
        print(json.dumps([
            {"id": e.plugin_id, "type": e.plugin_type, "origin": e.origin, "location": e.location,
             "description": e.description}
            for e in entries
        ], indent=2))
        return 0
    width = max([len(e.plugin_id) for e in entries] + [2])
    print(f"{'ID':<{width}}  {'TYPE':<9}  {'ORIGIN':<8}  DESCRIPTION")
    for e in entries:
        print(f"{e.plugin_id:<{width}}  {e.plugin_type:<9}  {e.origin:<8}  {e.description}")
    print("\n`pipeline-cli plugins describe <ID>` shows the parameters of a plugin.")
    return 0


def cmd_plugins_describe(args: argparse.Namespace) -> int:
    try:
        registry = _discover(_external_paths(args))
    except ConfigError as exc:
        return _error(exc)
    entry = registry.get(args.plugin_id)
    if entry is None:
        print(f"error: unknown plugin '{args.plugin_id}'{suggest(args.plugin_id, registry.ids())}", file=sys.stderr)
        return EXIT_STARTUP_ERROR
    schema = entry.cls.Config.model_json_schema(by_alias=True)
    if args.json:
        print(json.dumps({"id": entry.plugin_id, "type": entry.plugin_type, "origin": entry.origin,
                          "location": entry.location, "description": entry.description,
                          "params_schema": schema}, indent=2))
        return 0
    print(f"{entry.plugin_id} ({entry.plugin_type}, {entry.origin})")
    print(f"  {entry.description}")
    print(f"  location: {entry.location}")
    doc = (entry.cls.__doc__ or "").strip().splitlines()[1:]
    if any(line.strip() for line in doc):
        print()
        for line in doc:
            print(f"  {line.strip()}" if line.strip() else "")
    props = schema.get("properties", {})
    required = set(schema.get("required", []))
    fields = {f.alias or n: f for n, f in entry.cls.Config.model_fields.items()}
    print("\nParameters:")
    if not props:
        print("  (none)")
    for name, prop in props.items():
        if name in required:
            default = "required"
        else:
            value = fields[name].get_default(call_default_factory=True) if name in fields else prop.get("default")
            default = f"default: {json.dumps(value, default=str)}"
        print(f"  {name}: {_type_label(prop)}  ({default})")
        if prop.get("description"):
            print(f"      {prop['description']}")
    slot = {"source": "source", "processor": "processors", "sink": "sink"}[entry.plugin_type]
    example_params = {n: f"<{_type_label(props[n])}>" for n in props if n in required}
    print("\nExample:")
    if slot == "processors":
        print(f"  processors:\n    - plugin: {entry.plugin_id}\n      params: {json.dumps(example_params)}")
    else:
        print(f"  {slot}:\n    plugin: {entry.plugin_id}\n    params: {json.dumps(example_params)}")
    return 0


def cmd_plugins_check(args: argparse.Namespace) -> int:
    status = 0
    for d in args.directories:
        path = Path(d)
        if not path.is_dir():
            print(f"FAIL {d}: not a directory")
            status = 1
            continue
        problems = check_plugin_layout(path)
        if problems:
            status = 1
            print(f"FAIL {d}")
            for p in problems:
                print(f"  - {p}")
        else:
            print(f"OK   {d}")
    return status


# --------------------------------------------------------------------------- parser


def _add_discovery_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--plugin-dir", action="append", default=[], metavar="DIR",
                   help="extra plugin search path (repeatable; also $PIPELINE_PLUGIN_PATH)")


def _add_pipeline_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("-c", "--config", metavar="FILE", help="pipeline config file (.yaml/.yml/.json/.toml)")
    p.add_argument("--format", choices=["yaml", "json", "toml"], help="override config format detection")
    _add_discovery_args(p)
    g = p.add_argument_group("define or override plugins on the command line")
    g.add_argument("--source", action=_PluginFlagAction, const="source", metavar="ID", help="source plugin id")
    g.add_argument("--processor", action=_PluginFlagAction, const="processor", metavar="ID",
                   help="processor plugin id (repeatable, order matters; replaces the config's processors)")
    g.add_argument("--sink", action=_PluginFlagAction, const="sink", metavar="ID", help="sink plugin id")
    g.add_argument("--dead-letter", action=_PluginFlagAction, const="dead_letter", metavar="ID",
                   help="dead-letter sink plugin id")
    g.add_argument("-p", "--param", action=_ParamAction, metavar="KEY=VALUE",
                   help="parameter for the preceding plugin flag (repeatable)")
    g.add_argument("--set", action="append", default=[], metavar="PATH=VALUE",
                   help="override any config value, e.g. source.params.count=100 (repeatable)")
    e = p.add_argument_group("engine settings (override the config's engine section)")
    e.add_argument("--queue-size", type=int, metavar="N", help="capacity of each inter-stage queue (default 128)")
    e.add_argument("--metrics-interval", type=float, metavar="SEC", help="print metrics to stderr every SEC seconds")
    e.add_argument("--shutdown-timeout", type=float, metavar="SEC", help="force exit if draining takes longer")
    e.add_argument("--log-level", choices=["debug", "info", "warning", "error"])
    p.set_defaults(plugin_flags=None)


def build_parser() -> argparse.ArgumentParser:
    fmt = argparse.RawDescriptionHelpFormatter
    parser = argparse.ArgumentParser(prog="pipeline-cli", description=MAIN_DESCRIPTION, epilog=MAIN_EPILOG,
                                     formatter_class=fmt)
    parser.add_argument("--version", action="version", version=f"pipeline-cli {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="<command>")

    run = sub.add_parser("run", help="run a pipeline", description="Run a streaming pipeline.",
                         epilog=RUN_EPILOG, formatter_class=fmt)
    _add_pipeline_args(run)
    run.set_defaults(func=cmd_run)

    val = sub.add_parser("validate", help="validate a pipeline config without running it",
                         description="Resolve plugins and validate topology and every plugin's params "
                                     "(the same checks `run` performs before any data flows).",
                         formatter_class=fmt)
    _add_pipeline_args(val)
    val.set_defaults(func=cmd_validate)

    new = sub.add_parser("new-plugin", aliases=["scaffold"], help="generate a new plugin skeleton",
                         description="Generate the boilerplate of a custom plugin.", epilog=NEW_PLUGIN_EPILOG,
                         formatter_class=fmt)
    new.add_argument("--type", required=True, choices=PLUGIN_TYPES, help="plugin kind")
    new.add_argument("--name", required=True, help="plugin id in kebab-case, e.g. regex-router")
    new.add_argument("--output", default="./plugins", metavar="DIR", help="parent directory (default ./plugins)")
    new.add_argument("--class-name", help="Python class name (default: PascalCase of --name)")
    new.add_argument("--force", action="store_true", help="overwrite an existing plugin directory")
    new.set_defaults(func=cmd_new_plugin)

    plugins = sub.add_parser("plugins", help="list, describe or check plugins",
                             description="Inspect available plugins.", formatter_class=fmt)
    psub = plugins.add_subparsers(dest="plugins_command", metavar="<subcommand>")
    plist = psub.add_parser("list", help="list built-in and custom plugins")
    plist.add_argument("-c", "--config", metavar="FILE", help="also load plugin_paths from this config")
    plist.add_argument("--format", choices=["yaml", "json", "toml"])
    _add_discovery_args(plist)
    plist.add_argument("--json", action="store_true", help="machine readable output")
    plist.set_defaults(func=cmd_plugins_list)
    pdesc = psub.add_parser("describe", help="show a plugin's parameters")
    pdesc.add_argument("plugin_id", metavar="ID")
    pdesc.add_argument("-c", "--config", metavar="FILE", help="also load plugin_paths from this config")
    pdesc.add_argument("--format", choices=["yaml", "json", "toml"])
    _add_discovery_args(pdesc)
    pdesc.add_argument("--json", action="store_true", help="print the JSON schema of the params")
    pdesc.set_defaults(func=cmd_plugins_describe)
    pcheck = psub.add_parser("check", help="check plugin directories against the layout and contract")
    pcheck.add_argument("directories", nargs="+", metavar="DIR")
    pcheck.set_defaults(func=cmd_plugins_check)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        if args.command == "plugins":
            parser.parse_args(["plugins", "--help"])
        parser.print_help()
        return 0
    try:
        return int(args.func(args))
    except KeyboardInterrupt:
        return 130
    except BrokenPipeError:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
