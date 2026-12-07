"""Kernel-owned dead-letter routing boundary."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import traceback
from typing import Any

from .context import StageInfo
from .errors import RecordError
from .record import Record, iso_utc

log = logging.getLogger("pipeline.kernel")

_MAX_TRACEBACK_CHARS = 4000


def build_envelope(
    info: StageInfo,
    error: BaseException,
    *,
    record: Record | None = None,
    payload: Any = None,
) -> Record:
    """Wrap a rejected record/payload plus error metadata into a dead-letter record."""
    err: dict[str, Any] = {"type": type(error).__name__, "message": str(error) or repr(error)}
    if not isinstance(error, RecordError) and error.__traceback__ is not None:
        tb = "".join(traceback.format_exception(type(error), error, error.__traceback__))
        err["traceback"] = tb[-_MAX_TRACEBACK_CHARS:]
    data: dict[str, Any] = {
        "timestamp": iso_utc(),
        "plugin": info.plugin_id,
        "plugin_name": info.name,
        "stage": info.stage,
        "error": err,
        "record": record.data if record is not None else payload,
        "meta": record.meta() if record is not None else None,
    }
    if record is not None:
        return Record(data, record.trace_id, record.ingested_at, info.name)
    return Record(data, source=info.name)


def write_to_stderr(envelope: Record, reason: BaseException | str | None = None) -> None:
    """Last-resort sink: never lose a dead letter silently, never crash."""
    try:
        line = json.dumps({"dead_letter": envelope.data, "fallback_reason": str(reason) if reason else None},
                          ensure_ascii=False, default=str)
        sys.stderr.write(line + "\n")
        sys.stderr.flush()
    except Exception:  # pragma: no cover - stderr itself is gone
        pass


class DeadLetterRouter:
    """Delivers envelopes to the dead-letter stage through a bounded queue."""

    def __init__(self, queue: asyncio.Queue) -> None:
        self._queue = queue
        self.closed = False
        self.routed = 0

    async def route(
        self,
        info: StageInfo,
        error: BaseException,
        *,
        record: Record | None = None,
        payload: Any = None,
    ) -> None:
        try:
            envelope = build_envelope(info, error, record=record, payload=payload)
        except Exception as exc:  # pragma: no cover - defensive
            log.error("failed to build dead-letter envelope for %s: %s", info.label(), exc)
            return
        info.stats.dead_lettered += 1
        self.routed += 1
        log.debug("dead-lettered record from %s: %s", info.label(), error)
        if self.closed:
            write_to_stderr(envelope, "dead-letter sink already closed")
            return
        await self._queue.put(envelope)
