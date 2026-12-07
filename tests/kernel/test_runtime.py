"""Streaming runtime: ordering, cardinality, fault isolation, backpressure, shutdown."""

from __future__ import annotations

import asyncio
import random
import signal
import time
from typing import Any

from pipeline_engine.kernel.runtime import EXIT_FORCED, EXIT_OK, EXIT_RUNTIME_ERROR, EXIT_STARTUP_ERROR
from pipeline_engine.sdk import FatalPluginError, PluginConfig, Processor, Record, RecordError, Sink, Source
from tests.support import CollectSink, CounterSource, ListSource, make_pipeline, slot


def dlq() -> Any:
    return slot("dead_letter", CollectSink, name="dlq")


async def run(source, processors, sink, *, dead_letter=None, **engine):
    p = make_pipeline(source, processors, sink, dead_letter or dlq(), **engine)
    result = await p.run()
    return p, result


# --------------------------------------------------------------------------- plugins under test


class Identity(Processor):
    plugin_id = "identity"

    async def process(self, record: Record, emit) -> None:
        await emit(record)


class EvenTwiceOddNever(Processor):
    """1 -> 0..N: odd ids are dropped, even ids are emitted twice (as plain dicts)."""

    plugin_id = "even-twice"

    async def process(self, record: Record, emit) -> None:
        if record.data["id"] % 2 == 0:
            await emit({**record.data, "copy": 0})
            await emit({**record.data, "copy": 1})


class CountConfig(PluginConfig):
    size: int = 10


class Counter(Processor):
    """N -> 1: emits {"count": n} every ``size`` records and the remainder on flush."""

    plugin_id = "counter"
    Config = CountConfig

    async def setup(self) -> None:
        self.n = 0

    async def process(self, record: Record, emit) -> None:
        self.n += 1
        if self.n == self.config.size:
            await emit({"count": self.n, "trigger": "size"})
            self.n = 0

    async def flush(self, emit) -> None:
        if self.n:
            await emit({"count": self.n, "trigger": "flush"})
            self.n = 0


class ChaosConfig(PluginConfig):
    seed: int = 0
    ratio: float = 0.3


class ChaosMonkey(Processor):
    """Raises a random exception type for ~ratio of the records."""

    plugin_id = "chaos-monkey"
    Config = ChaosConfig
    ERRORS = (ValueError, KeyError, TypeError, ZeroDivisionError, RecordError, AttributeError, RuntimeError)

    async def setup(self) -> None:
        self.rng = random.Random(self.config.seed)
        self.raised: list[int] = []

    async def process(self, record: Record, emit) -> None:
        if self.rng.random() < self.config.ratio:
            self.raised.append(record.data["id"])
            raise self.rng.choice(self.ERRORS)(f"boom on {record.data['id']}")
        await emit(record)


class ProbeConfig(PluginConfig):
    log: Any = None
    count: int = 3
    fail_setup: bool = False


class _Probe:
    config: ProbeConfig

    def note(self, event: str) -> None:
        self.config.log.append(f"{self.ctx.name}.{event}")

    async def setup(self) -> None:
        if self.config.fail_setup:
            self.note("setup-failed")
            raise RuntimeError("cannot connect")
        self.note("setup")

    async def teardown(self) -> None:
        self.note("teardown")


class ProbeSource(_Probe, Source):
    plugin_id = "probe-source"
    Config = ProbeConfig

    async def read(self):
        for i in range(self.config.count):
            yield {"id": i}


class ProbeProcessor(_Probe, Processor):
    plugin_id = "probe-processor"
    Config = ProbeConfig

    async def process(self, record: Record, emit) -> None:
        await emit(record)

    async def flush(self, emit) -> None:
        self.note("flush")
        await emit({"flushed_by": self.ctx.name})


class ProbeSink(_Probe, Sink):
    plugin_id = "probe-sink"
    Config = ProbeConfig

    async def write(self, record: Record) -> None:
        self.note("write")

    async def flush(self) -> None:
        self.note("flush")


# --------------------------------------------------------------------------- ordering & cardinality


async def test_records_keep_fifo_order_and_trace_lineage():
    p, result = await run(slot("source", CounterSource, {"count": 2000}),
                          [slot("processors[0]", Identity, name="a"), slot("processors[1]", Identity, name="b")],
                          slot("sink", CollectSink), queue_size=4)
    sink = p.instances["sink"]
    assert result.exit_code == EXIT_OK and result.reason == "eof"
    assert [r["id"] for r in sink.data] == list(range(2000))
    assert len({r.trace_id for r in sink.records}) == 2000
    assert all(r.source == "counter-source" for r in sink.records)
    assert result.stages["a"] == {"in": 2000, "out": 2000, "dead_lettered": 0}


async def test_emit_supports_zero_one_or_many_outputs_and_inherits_lineage():
    p, result = await run(slot("source", CounterSource, {"count": 10}), [slot("processors[0]", EvenTwiceOddNever)],
                          slot("sink", CollectSink))
    records = p.instances["sink"].records
    assert [(r.data["id"], r.data["copy"]) for r in records] == [(i, c) for i in range(0, 10, 2) for c in (0, 1)]
    assert records[0].trace_id == records[1].trace_id != records[2].trace_id
    assert result.stages["even-twice"] == {"in": 10, "out": 10, "dead_lettered": 0}


async def test_stateful_processor_flushes_remainder_at_end_of_stream():
    p, _ = await run(slot("source", CounterSource, {"count": 25}), [slot("processors[0]", Counter)],
                     slot("sink", CollectSink))
    assert p.instances["sink"].data == [{"count": 10, "trigger": "size"}, {"count": 10, "trigger": "size"},
                                        {"count": 5, "trigger": "flush"}]


# --------------------------------------------------------------------------- fault isolation


async def test_random_exceptions_never_crash_and_every_record_is_accounted_for():
    total = 3000
    p, result = await run(slot("source", CounterSource, {"count": total}),
                          [slot("processors[0]", ChaosMonkey, {"seed": 11, "ratio": 0.25}, name="monkey")],
                          slot("sink", CollectSink), queue_size=8)
    out, dead = p.instances["sink"].data, p.instances["dead_letter"].data
    monkey = p.instances["processors[0]"]
    assert result.exit_code == EXIT_OK
    assert len(out) + len(dead) == total
    assert [d["record"]["id"] for d in dead] == monkey.raised
    assert {d["error"]["type"] for d in dead} == {e.__name__ for e in ChaosMonkey.ERRORS}
    assert result.dead_letters == len(dead) == result.stages["monkey"]["dead_lettered"]


async def test_dead_letter_envelope_is_built_by_the_kernel():
    p, _ = await run(slot("source", CounterSource, {"count": 200}),
                     [slot("processors[0]", ChaosMonkey, {"seed": 1, "ratio": 0.5}, name="monkey")],
                     slot("sink", CollectSink))
    envelopes = p.instances["dead_letter"].data
    by_type = {e["error"]["type"]: e for e in envelopes}
    env = by_type["ValueError"]
    assert set(env) == {"timestamp", "plugin", "plugin_name", "stage", "error", "record", "meta"}
    assert env["plugin"] == "chaos-monkey" and env["plugin_name"] == "monkey" and env["stage"] == "processors[0]"
    assert env["timestamp"].endswith("Z") and "T" in env["timestamp"]
    assert env["error"]["message"].startswith("boom on")
    assert "Traceback" in env["error"]["traceback"], "unexpected exceptions carry a traceback"
    assert "traceback" not in by_type["RecordError"]["error"], "RecordError is an expected rejection"
    assert env["record"] == {"id": env["record"]["id"]}, "the original input record is preserved"
    assert set(env["meta"]) == {"trace_id", "ingested_at", "source"}


async def test_sink_write_errors_are_dead_lettered():
    class Picky(Sink):
        plugin_id = "picky-sink"

        async def setup(self) -> None:
            self.ok = 0

        async def write(self, record: Record) -> None:
            if record.data["id"] % 3 == 0:
                raise OSError("disk says no")
            self.ok += 1

    p, result = await run(slot("source", CounterSource, {"count": 30}), [], slot("sink", Picky))
    assert result.exit_code == EXIT_OK
    assert p.instances["sink"].ok == 20
    assert [d["record"]["id"] for d in p.instances["dead_letter"].data] == list(range(0, 30, 3))


async def test_fatal_sink_error_stops_gracefully_and_routes_the_rest_to_dlq():
    class Breaks(Sink):
        plugin_id = "breaks-sink"

        async def setup(self) -> None:
            self.ok = 0

        async def write(self, record: Record) -> None:
            if record.data["id"] == 10:
                raise FatalPluginError("broken pipe")
            self.ok += 1

    p, result = await run(slot("source", CounterSource, {"count": None}), [], slot("sink", Breaks), queue_size=4)
    src, dead = p.instances["source"], p.instances["dead_letter"].data
    assert result.exit_code == EXIT_RUNTIME_ERROR and result.reason == "fatal:breaks-sink"
    assert p.instances["sink"].ok == 10
    assert [d["record"]["id"] for d in dead] == list(range(10, src.produced))
    assert all(d["error"]["type"] == "FatalPluginError" for d in dead)


async def test_source_exception_drains_what_was_read_and_exits_1():
    class Flaky(Source):
        plugin_id = "flaky-source"

        async def read(self):
            for i in range(5):
                yield {"id": i}
            raise ConnectionError("upstream went away")

    p, result = await run(slot("source", Flaky), [slot("processors[0]", Counter, {"size": 100})],
                          slot("sink", CollectSink))
    assert result.exit_code == EXIT_RUNTIME_ERROR and result.reason == "source-error"
    assert p.instances["sink"].data == [{"count": 5, "trigger": "flush"}]
    [env] = p.instances["dead_letter"].data
    assert env["error"]["type"] == "ConnectionError" and env["stage"] == "source"


async def test_non_dict_items_from_sources_and_emit_are_dead_lettered():
    class EmitsList(Processor):
        plugin_id = "emits-list"

        async def process(self, record: Record, emit) -> None:
            await emit([record.data] if record.data.get("bad") else record)

    p, result = await run(slot("source", ListSource, {"items": [1, {"a": 1}, None, "x", {"bad": True}]}),
                          [slot("processors[0]", EmitsList)], slot("sink", CollectSink))
    assert result.exit_code == EXIT_OK
    assert p.instances["sink"].data == [{"a": 1}]
    types = [d["error"]["type"] for d in p.instances["dead_letter"].data]
    assert types == ["TypeError", "TypeError", "TypeError"]


async def test_source_can_dead_letter_raw_payloads_via_ctx():
    class Parser(Source):
        plugin_id = "parser-source"

        async def read(self):
            for line in ["1", "x", "3"]:
                if line.isdigit():
                    yield {"n": int(line)}
                else:
                    await self.ctx.dead_letter({"line": line}, "not a number")

    p, _ = await run(slot("source", Parser), [], slot("sink", CollectSink))
    assert p.instances["sink"].data == [{"n": 1}, {"n": 3}]
    [env] = p.instances["dead_letter"].data
    assert env["record"] == {"line": "x"} and env["error"] == {"type": "RecordError", "message": "not a number"}
    assert env["meta"] is None


async def test_failing_dead_letter_sink_falls_back_to_stderr(capsys):
    class BrokenDlq(Sink):
        plugin_id = "broken-dlq"

        async def write(self, record: Record) -> None:
            raise OSError("read-only file system")

    p, result = await run(slot("source", CounterSource, {"count": 20}),
                          [slot("processors[0]", ChaosMonkey, {"ratio": 1.0})], slot("sink", CollectSink),
                          dead_letter=slot("dead_letter", BrokenDlq))
    assert result.exit_code == EXIT_OK
    err = capsys.readouterr().err
    assert err.count('"fallback_reason"') == 20 and "read-only file system" in err


# --------------------------------------------------------------------------- lifecycle & shutdown


async def test_lifecycle_order_on_end_of_stream():
    log: list[str] = []
    params = {"log": log, "count": 2}
    p, result = await run(
        slot("source", ProbeSource, params, name="src"),
        [slot("processors[0]", ProbeProcessor, params, name="p1"),
         slot("processors[1]", ProbeProcessor, params, name="p2")],
        slot("sink", ProbeSink, params, name="snk"),
        dead_letter=slot("dead_letter", ProbeSink, params, name="dlq"),
    )
    assert result.exit_code == EXIT_OK
    assert log[:5] == ["dlq.setup", "snk.setup", "p2.setup", "p1.setup", "src.setup"]
    shutdown = [e for e in log if not e.endswith(("write", "setup"))]
    assert shutdown == ["src.teardown", "p1.flush", "p1.teardown", "p2.flush", "p2.teardown",
                        "snk.flush", "snk.teardown", "dlq.flush", "dlq.teardown"]
    last_write = max(i for i, e in enumerate(log) if e == "snk.write")
    assert last_write < log.index("snk.flush")
    # 2 records + p1's flush output (passed through p2) + p2's flush output
    assert log.count("snk.write") == 4


async def test_setup_failure_aborts_before_any_data_and_tears_down_in_reverse():
    log: list[str] = []
    ok = {"log": log}
    p, result = await run(
        slot("source", ProbeSource, ok, name="src"),
        [slot("processors[0]", ProbeProcessor, {"log": log, "fail_setup": True}, name="p1"),
         slot("processors[1]", ProbeProcessor, ok, name="p2")],
        slot("sink", ProbeSink, ok, name="snk"),
        dead_letter=slot("dead_letter", ProbeSink, ok, name="dlq"),
    )
    assert result.exit_code == EXIT_STARTUP_ERROR and result.reason == "startup-failed"
    assert "processors[0] (p1: probe-processor): setup() failed: RuntimeError: cannot connect" in result.error
    assert log == ["dlq.setup", "snk.setup", "p2.setup", "p1.setup-failed",
                   "p2.teardown", "snk.teardown", "dlq.teardown"]


async def test_stop_request_loses_nothing_the_source_produced():
    class Ticking(Source):
        plugin_id = "ticking-source"

        async def setup(self) -> None:
            self.produced = 0

        async def read(self):
            while True:
                await asyncio.sleep(0.0005)  # the stop request usually lands here
                self.produced += 1
                yield {"id": self.produced - 1}

    p = make_pipeline(slot("source", Ticking), [slot("processors[0]", Counter, {"size": 64})],
                      slot("sink", CollectSink, {"delay": 0.001}), dlq(), queue_size=8)
    loop = asyncio.get_running_loop()
    loop.call_later(0.3, p.request_stop, "test")
    result = await p.run()
    batches = p.instances["sink"].data
    assert result.exit_code == EXIT_OK and result.reason == "test"
    assert sum(b["count"] for b in batches) == p.instances["source"].produced > 0
    assert batches[-1]["trigger"] == "flush"


async def test_backpressure_bounds_in_flight_records():
    qsize, n_proc = 8, 2
    p = make_pipeline(slot("source", CounterSource, {"count": None}),
                      [slot(f"processors[{i}]", Identity, name=f"id{i}") for i in range(n_proc)],
                      slot("sink", CollectSink, {"delay": 0.002}), dlq(), queue_size=qsize)
    gaps: list[int] = []

    async def sample() -> None:
        while "sink" not in p.instances or not hasattr(p.instances["sink"], "records"):
            await asyncio.sleep(0.001)
        src, sink = p.instances["source"], p.instances["sink"]
        for _ in range(150):
            gaps.append(src.produced - len(sink.records))
            await asyncio.sleep(0.003)
        p.request_stop("test")

    sampler = asyncio.create_task(sample())
    result = await p.run()
    await sampler
    # queues + one record held by each stage + the one being produced
    bound = qsize * (n_proc + 1) + (n_proc + 2) + 1
    assert result.exit_code == EXIT_OK
    assert max(gaps) <= bound, f"in-flight {max(gaps)} exceeds {bound}"
    assert max(gaps) >= qsize * (n_proc + 1), "queues should fill up when the sink is slow"
    assert p.instances["source"].produced == len(p.instances["sink"].records), "everything drained on stop"


async def test_tick_fires_under_continuous_load():
    class Ticker(Processor):
        plugin_id = "ticker"
        tick_interval = 0.02

        async def setup(self) -> None:
            self.ticks = 0

        async def process(self, record: Record, emit) -> None:
            pass

        async def on_tick(self, emit) -> None:
            self.ticks += 1
            await emit({"tick": self.ticks})

    p = make_pipeline(slot("source", CounterSource, {"count": None}), [slot("processors[0]", Ticker)],
                      slot("sink", CollectSink), dlq(), queue_size=4)
    asyncio.get_running_loop().call_later(0.3, p.request_stop, "test")
    await p.run()
    ticks = p.instances["processors[0]"].ticks
    assert ticks >= 5, f"only {ticks} ticks in 0.3s with tick_interval=0.02"
    assert p.instances["sink"].data[:2] == [{"tick": 1}, {"tick": 2}]


async def test_second_signal_forces_exit_130():
    class Stuck(Sink):
        plugin_id = "stuck-sink"

        async def write(self, record: Record) -> None:
            await asyncio.sleep(3600)

    p = make_pipeline(slot("source", CounterSource, {"count": None}), [], slot("sink", Stuck), dlq(), queue_size=2)
    loop = asyncio.get_running_loop()
    loop.call_later(0.05, p._on_signal, signal.SIGTERM)
    loop.call_later(0.15, p._on_signal, signal.SIGTERM)
    started = time.monotonic()
    result = await p.run()
    assert result.exit_code == EXIT_FORCED and result.reason == "forced"
    assert time.monotonic() - started < 2


async def test_shutdown_timeout_forces_exit_1():
    class Stuck(Sink):
        plugin_id = "stuck-sink"

        async def write(self, record: Record) -> None:
            await asyncio.sleep(3600)

    p = make_pipeline(slot("source", CounterSource, {"count": None}), [], slot("sink", Stuck), dlq(),
                      queue_size=2, shutdown_timeout=0.2)
    asyncio.get_running_loop().call_later(0.05, p.request_stop, "test")
    result = await p.run()
    assert result.exit_code == EXIT_RUNTIME_ERROR and result.reason == "shutdown-timeout"
