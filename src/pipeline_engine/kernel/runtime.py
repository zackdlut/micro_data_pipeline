"""Streaming runtime of the microkernel.

Topology: ``SourcePump -> Q0 -> Processor_1 -> Q1 -> ... -> Q_k -> SinkStage``, plus a
``DeadLetterStage`` fed by every other stage. Each stage is one asyncio task and every
queue is bounded, so a slow consumer suspends its producer (``await queue.put``) and the
backpressure travels all the way to the source, which is simply not pulled any more.

Shutdown is data-driven: an end-of-stream marker (EOS) is queued *behind* all in-flight
records; each stage drains, flushes, tears down and forwards EOS downstream.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
from dataclasses import dataclass, field
from typing import Any

from .context import PluginContext, StageInfo
from .contracts import Plugin, PluginConfig, Processor, Sink, Source
from .deadletter import DeadLetterRouter, write_to_stderr
from .errors import FatalPluginError
from .metrics import MetricsReporter, mb, peak_rss_bytes
from .record import Record
from .validation import PipelineDefinition, PluginSlot

log = logging.getLogger("pipeline.kernel")

EXIT_OK = 0
EXIT_RUNTIME_ERROR = 1
EXIT_STARTUP_ERROR = 2
EXIT_FORCED = 130

_FORCED_TEARDOWN_TIMEOUT = 5.0


class _Marker:
    __slots__ = ("name",)

    def __init__(self, name: str) -> None:
        self.name = name

    def __repr__(self) -> str:
        return f"<{self.name}>"


EOS = _Marker("end-of-stream")
_TICK = _Marker("tick")


class _StartupFailed(Exception):
    pass


class Emitter:
    """The ``emit`` callable handed to processors.

    Plain dicts are wrapped into records that inherit the lineage of the record
    currently being processed (or start a new lineage from ``flush``/``on_tick``).
    """

    __slots__ = ("_put", "_stats", "_origin", "current")

    def __init__(self, queue: asyncio.Queue, info: StageInfo) -> None:
        self._put = queue.put
        self._stats = info.stats
        self._origin = info.name
        self.current: Record | None = None

    async def __call__(self, item: Record | dict[str, Any]) -> None:
        if item.__class__ is not Record:
            if isinstance(item, dict):
                cur = self.current
                item = cur.derive(item) if cur is not None else Record(item, source=self._origin)
            elif not isinstance(item, Record):
                raise TypeError(f"emit() expects a dict or Record, got {type(item).__name__}")
        self._stats.emitted += 1
        await self._put(item)


class _StderrDeadLetterSink(Sink):
    """Fallback dead-letter sink used when none is configured."""

    plugin_id = "kernel-stderr-dead-letter"

    async def write(self, record: Record) -> None:
        write_to_stderr(record)


@dataclass
class RunResult:
    exit_code: int
    reason: str
    duration_s: float
    peak_rss_mb: float
    dead_letters: int
    stages: dict[str, dict[str, int]] = field(default_factory=dict)
    error: str | None = None

    def summary(self) -> dict[str, Any]:
        return {
            "event": "summary",
            "exit_code": self.exit_code,
            "reason": self.reason,
            "duration_s": round(self.duration_s, 3),
            "peak_rss_mb": self.peak_rss_mb,
            "dead_letters": self.dead_letters,
            "stages": self.stages,
            **({"error": self.error} if self.error else {}),
        }


class Pipeline:
    """Runs one validated :class:`PipelineDefinition` to completion."""

    def __init__(self, definition: PipelineDefinition, *, install_signal_handlers: bool = True) -> None:
        self.definition = definition
        self._install_signals = install_signal_handlers
        self.instances: dict[str, Plugin] = {}
        self._exit_code = EXIT_OK
        self._reason = "eof"
        self._error: str | None = None
        self._forced = False
        self._signal_count = 0
        self._pump_task: asyncio.Task | None = None
        self._pump_in_source = False
        self._run_task: asyncio.Task | None = None
        self._stage_tasks: list[asyncio.Task] = []
        self._queues: list[asyncio.Queue] = []
        self._setup_done: list[tuple[PluginSlot, Plugin]] = []
        self._setup_ok: set[int] = set()
        self._torn_down: set[int] = set()
        self._shutdown_timer: asyncio.TimerHandle | None = None
        self._signals: list[int] = []
        self._started_at = 0.0
        self._stop_event: asyncio.Event | None = None

    # ------------------------------------------------------------------ control

    @property
    def stopping(self) -> bool:
        return self._stop_event is not None and self._stop_event.is_set()

    def request_stop(self, reason: str = "requested", exit_code: int | None = None) -> None:
        """Begin a graceful shutdown: stop the source, drain, flush, teardown."""
        if exit_code is not None:
            self._set_exit(exit_code)
        if self._stop_event is None or self._stop_event.is_set():
            return
        self._reason = reason
        self._stop_event.set()
        log.info("shutdown requested (%s): source stopped, draining in-flight records", reason)
        pump = self._pump_task
        if self._pump_in_source and pump is not None and not pump.done():
            # The pump is blocked inside the source (socket read, sleep...): no record is
            # held by the kernel at this point, so cancelling it cannot lose accepted data.
            pump.cancel()
        timeout = self.definition.engine.shutdown_timeout
        if timeout:
            self._shutdown_timer = asyncio.get_running_loop().call_later(timeout, self._on_shutdown_timeout)

    def _on_shutdown_timeout(self) -> None:
        log.error("graceful shutdown exceeded %.1fs; forcing exit", self.definition.engine.shutdown_timeout)
        self._force("shutdown-timeout", EXIT_RUNTIME_ERROR)

    def _force(self, reason: str, exit_code: int) -> None:
        if self._forced:
            return
        self._forced = True
        self._reason = reason
        self._set_exit(exit_code)
        if self._stop_event is not None:
            self._stop_event.set()
        pending = [t for t in self._stage_tasks if not t.done()]
        for task in pending:
            task.cancel()
        if not self._stage_tasks and self._run_task is not None and not self._run_task.done():
            self._run_task.cancel()

    def _set_exit(self, code: int) -> None:
        self._exit_code = max(self._exit_code, code)

    def _on_signal(self, signum: int) -> None:
        name = signal.Signals(signum).name
        self._signal_count += 1
        if self._signal_count == 1:
            log.warning("received %s: graceful shutdown started (send it again to force exit)", name)
            self.request_stop(f"signal:{name}")
        else:
            log.error("received %s again: forcing exit without draining", name)
            self._force("forced", EXIT_FORCED)

    def _add_signal_handlers(self) -> None:
        if not self._install_signals:
            return
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._on_signal, sig)
                self._signals.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):  # pragma: no cover
                pass

    def _remove_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in self._signals:
            loop.remove_signal_handler(sig)
        self._signals.clear()

    # ------------------------------------------------------------------ lifecycle

    async def run(self) -> RunResult:
        self._run_task = asyncio.current_task()
        self._started_at = time.monotonic()
        self._stop_event = asyncio.Event()
        self._dlq_queue: asyncio.Queue = asyncio.Queue(self.definition.engine.queue_size)
        self._router = DeadLetterRouter(self._dlq_queue)
        d = self.definition
        self._dlq_slot = d.dead_letter or PluginSlot(
            StageInfo("dead_letter", "stderr", _StderrDeadLetterSink.plugin_id), _StderrDeadLetterSink, PluginConfig()
        )
        self._add_signal_handlers()
        try:
            try:
                self._instantiate()
                await self._setup_all()
            except _StartupFailed as exc:
                self._error = str(exc)
                self._reason = "startup-failed"
                self._set_exit(EXIT_STARTUP_ERROR)
                log.error("startup failed: %s", exc)
                await self._teardown_remaining()
                return self._result()
            if self.stopping:
                log.info("stop requested during startup; tearing down")
                await self._teardown_remaining()
                return self._result()
            await self._stream()
        except asyncio.CancelledError:
            if not self._forced:
                raise
            task = asyncio.current_task()
            if task is not None:
                task.uncancel()
            await self._teardown_remaining()
        finally:
            if self._shutdown_timer is not None:
                self._shutdown_timer.cancel()
            self._remove_signal_handlers()
        return self._result()

    def _instantiate(self) -> None:
        d = self.definition
        assert self._stop_event is not None
        for slot in [d.source, *d.processors, d.sink, self._dlq_slot]:
            ctx = PluginContext(slot.info, self._router, self._stop_event)
            try:
                instance = slot.cls(slot.config, ctx)
            except Exception as exc:
                raise _StartupFailed(f"{slot.info.label()}: constructor raised {type(exc).__name__}: {exc}") from exc
            self.instances[slot.info.stage] = instance

    async def _setup_all(self) -> None:
        d = self.definition
        order = [self._dlq_slot, d.sink, *reversed(d.processors), d.source]
        for slot in order:
            if self.stopping:
                return
            instance = self.instances[slot.info.stage]
            try:
                await instance.setup()
            except Exception as exc:
                raise _StartupFailed(f"{slot.info.label()}: setup() failed: {type(exc).__name__}: {exc}") from exc
            self._setup_done.append((slot, instance))
            self._setup_ok.add(id(instance))

    async def _teardown(self, slot: PluginSlot, instance: Plugin) -> None:
        key = id(instance)
        if key in self._torn_down or key not in self._setup_ok:
            return
        self._torn_down.add(key)
        try:
            if self._forced:
                await asyncio.wait_for(instance.teardown(), _FORCED_TEARDOWN_TIMEOUT)
            else:
                await instance.teardown()
        except Exception as exc:
            log.error("%s teardown() failed: %s: %s", slot.info.label(), type(exc).__name__, exc)
            self._set_exit(EXIT_RUNTIME_ERROR)

    async def _teardown_remaining(self) -> None:
        for slot, instance in reversed(self._setup_done):
            await self._teardown(slot, instance)

    def _result(self) -> RunResult:
        d = self.definition
        stages = {s.info.name: s.info.stats.as_dict() for s in [d.source, *d.processors, d.sink]}
        stages[self._dlq_slot.info.name] = self._dlq_slot.info.stats.as_dict()
        result = RunResult(
            exit_code=self._exit_code,
            reason=self._reason,
            duration_s=time.monotonic() - self._started_at,
            peak_rss_mb=mb(peak_rss_bytes()),
            dead_letters=self._router.routed,
            stages=stages,
            error=self._error,
        )
        log.info(json.dumps(result.summary()))
        return result

    def _snapshot(self) -> dict[str, Any]:
        d = self.definition
        return {
            "uptime_s": time.monotonic() - self._started_at,
            "source_out": d.source.info.stats.emitted,
            "sink_in": d.sink.info.stats.received,
            "queue_depths": [q.qsize() for q in self._queues],
            "queue_capacity": d.engine.queue_size,
            "dead_letters": self._router.routed,
            "stages": {s.info.name: s.info.stats.as_dict() for s in [d.source, *d.processors, d.sink]},
        }

    # ------------------------------------------------------------------ streaming

    async def _stream(self) -> None:
        d = self.definition
        qsize = d.engine.queue_size
        n = len(d.processors)
        self._queues = [asyncio.Queue(qsize) for _ in range(n + 1)]
        self._pump_task = asyncio.create_task(
            self._run_source(d.source, self.instances["source"], self._queues[0]), name="stage:source"
        )
        main = [self._pump_task]
        for i, slot in enumerate(d.processors):
            main.append(asyncio.create_task(
                self._run_processor(slot, self.instances[slot.info.stage], self._queues[i], self._queues[i + 1]),
                name=f"stage:{slot.info.stage}",
            ))
        main.append(asyncio.create_task(self._run_sink(d.sink, self.instances["sink"], self._queues[n]), name="stage:sink"))
        dlq_task = asyncio.create_task(self._run_dead_letter(self._dlq_slot, self.instances["dead_letter"]),
                                       name="stage:dead_letter")
        self._stage_tasks = [*main, dlq_task]
        reporter = MetricsReporter(d.engine.metrics_interval, self._snapshot)
        reporter.start()
        log.info("pipeline started: %s", d.describe())
        try:
            done, pending = await asyncio.wait(main, return_when=asyncio.FIRST_EXCEPTION)
            crashed = [t for t in done if not t.cancelled() and t.exception() is not None]
            if crashed:
                for task in crashed:
                    exc = task.exception()
                    log.critical("internal error in %s: %r", task.get_name(), exc, exc_info=exc)
                self._error = f"internal error in {crashed[0].get_name()}: {crashed[0].exception()!r}"
                self._set_exit(EXIT_RUNTIME_ERROR)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            if self._forced:
                dlq_task.cancel()
                await asyncio.gather(dlq_task, return_exceptions=True)
            else:
                await self._dlq_queue.put(EOS)
                try:
                    await dlq_task
                except Exception as exc:
                    log.critical("internal error in dead-letter stage: %r", exc, exc_info=exc)
                    self._set_exit(EXIT_RUNTIME_ERROR)
        finally:
            await reporter.stop()
            await self._teardown_remaining()

    async def _run_source(self, slot: PluginSlot, source: Source, out_q: asyncio.Queue) -> None:
        info = slot.info
        stats = info.stats
        name = info.name
        put = out_q.put
        route = self._router.route
        stop = self._stop_event
        assert stop is not None
        agen: Any = None
        try:
            agen = source.read()
            anext_ = agen.__anext__
        except Exception as exc:
            log.error("%s read() did not return an async iterator: %s", info.label(), exc)
            await route(info, exc)
            self.request_stop("source-error", EXIT_RUNTIME_ERROR)
            agen = None
        if agen is not None:
            try:
                while not stop.is_set():
                    self._pump_in_source = True
                    try:
                        item = await anext_()
                    except StopAsyncIteration:
                        break
                    except asyncio.CancelledError:
                        if stop.is_set() and not self._forced:
                            task = asyncio.current_task()
                            if task is not None:
                                task.uncancel()
                            break
                        raise
                    except Exception as exc:
                        log.error("%s failed: %s: %s; shutting down gracefully", info.label(), type(exc).__name__, exc)
                        await route(info, exc)
                        self.request_stop("source-error", EXIT_RUNTIME_ERROR)
                        break
                    finally:
                        self._pump_in_source = False
                    if item.__class__ is not Record:
                        if isinstance(item, dict):
                            item = Record(item, source=name)
                        elif item is None:
                            continue
                        elif not isinstance(item, Record):
                            err = TypeError(f"source yielded {type(item).__name__}; expected a dict or Record")
                            await route(info, err, payload=repr(item)[:1000])
                            continue
                    if not item.source:
                        item.source = name
                    stats.emitted += 1
                    await put(item)
            finally:
                self._pump_in_source = False
                aclose = getattr(agen, "aclose", None)
                if aclose is not None:
                    try:
                        await aclose()
                    except Exception as exc:
                        log.warning("%s: error while closing read(): %s", info.label(), exc)
        await self._teardown(slot, source)
        await put(EOS)

    async def _run_processor(self, slot: PluginSlot, proc: Processor, in_q: asyncio.Queue, out_q: asyncio.Queue) -> None:
        info = slot.info
        stats = info.stats
        route = self._router.route
        emitter = Emitter(out_q, info)
        process = proc.process
        get = in_q.get
        tick = proc.tick_interval
        loop = asyncio.get_running_loop()
        next_tick = loop.time() + tick if tick else 0.0
        while True:
            if not tick:
                item = await get()
            elif not in_q.empty():
                item = in_q.get_nowait()
            else:
                item = _TICK
                timeout = next_tick - loop.time()
                if timeout > 0:
                    try:
                        item = await asyncio.wait_for(get(), timeout)
                    except TimeoutError:
                        item = _TICK
            if item is EOS:
                break
            if item is not _TICK:
                stats.received += 1
                emitter.current = item
                try:
                    await process(item, emitter)
                except FatalPluginError as exc:
                    await route(info, exc, record=item)
                    self.request_stop(f"fatal:{info.name}", EXIT_RUNTIME_ERROR)
                except Exception as exc:
                    await route(info, exc, record=item)
                emitter.current = None
            if tick and loop.time() >= next_tick:
                try:
                    await proc.on_tick(emitter)
                except Exception as exc:
                    await route(info, exc, payload={"phase": "on_tick"})
                next_tick = loop.time() + tick
        emitter.current = None
        try:
            await proc.flush(emitter)
        except Exception as exc:
            log.error("%s flush() failed: %s", info.label(), exc)
            await route(info, exc, payload={"phase": "flush"})
        await self._teardown(slot, proc)
        await out_q.put(EOS)

    async def _run_sink(self, slot: PluginSlot, sink: Sink, in_q: asyncio.Queue) -> None:
        info = slot.info
        stats = info.stats
        route = self._router.route
        write = sink.write
        get = in_q.get
        broken: BaseException | None = None
        while True:
            item = await get()
            if item is EOS:
                break
            stats.received += 1
            if broken is not None:
                await route(info, broken, record=item)
                continue
            try:
                await write(item)
                stats.emitted += 1
            except FatalPluginError as exc:
                broken = exc
                log.error("%s is no longer writable (%s); remaining records go to the dead-letter sink", info.label(), exc)
                await route(info, exc, record=item)
                self.request_stop(f"fatal:{info.name}", EXIT_RUNTIME_ERROR)
            except Exception as exc:
                await route(info, exc, record=item)
        try:
            await sink.flush()
        except Exception as exc:
            log.error("%s flush() failed: %s: %s", info.label(), type(exc).__name__, exc)
            self._set_exit(EXIT_RUNTIME_ERROR)
        await self._teardown(slot, sink)

    async def _run_dead_letter(self, slot: PluginSlot, sink: Sink) -> None:
        info = slot.info
        stats = info.stats
        get = self._dlq_queue.get
        broken = False
        while True:
            item = await get()
            if item is EOS:
                break
            stats.received += 1
            if broken:
                write_to_stderr(item, "dead-letter sink unavailable")
                continue
            try:
                await sink.write(item)
                stats.emitted += 1
            except FatalPluginError as exc:
                broken = True
                log.error("%s failed permanently (%s); dead letters fall back to stderr", info.label(), exc)
                write_to_stderr(item, exc)
                self._set_exit(EXIT_RUNTIME_ERROR)
            except Exception as exc:
                write_to_stderr(item, exc)
        self._router.closed = True
        try:
            await sink.flush()
        except Exception as exc:
            log.error("%s flush() failed: %s", info.label(), exc)
            self._set_exit(EXIT_RUNTIME_ERROR)
        await self._teardown(slot, sink)
