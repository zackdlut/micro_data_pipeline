"""Process memory sampling and periodic pipeline metrics."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import resource
import sys
import time
from collections.abc import Callable
from typing import Any

log = logging.getLogger("pipeline.metrics")

try:
    _PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")
except (ValueError, OSError, AttributeError):  # pragma: no cover - non-POSIX
    _PAGE_SIZE = 4096


def rss_bytes() -> int:
    """Current resident set size."""
    try:
        with open("/proc/self/statm", "rb") as fh:
            return int(fh.read().split()[1]) * _PAGE_SIZE
    except OSError:  # pragma: no cover - non-Linux
        return peak_rss_bytes()


def peak_rss_bytes() -> int:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def mb(n: int) -> float:
    return round(n / (1024 * 1024), 1)


class MetricsReporter:
    """Logs one JSON line every ``interval`` seconds: queue depths, rates, RSS."""

    def __init__(self, interval: float, snapshot: Callable[[], dict[str, Any]]) -> None:
        self.interval = interval
        self._snapshot = snapshot
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if self.interval > 0:
            self._task = asyncio.create_task(self._run(), name="metrics")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        last = self._snapshot()
        last_t = time.monotonic()
        while True:
            await asyncio.sleep(self.interval)
            snap = self._snapshot()
            now = time.monotonic()
            dt = max(now - last_t, 1e-9)
            line = {
                "event": "metrics",
                "uptime_s": round(snap["uptime_s"], 1),
                "rss_mb": mb(rss_bytes()),
                "source_rate": round((snap["source_out"] - last["source_out"]) / dt, 1),
                "sink_rate": round((snap["sink_in"] - last["sink_in"]) / dt, 1),
                "queue_depths": snap["queue_depths"],
                "queue_capacity": snap["queue_capacity"],
                "dead_letters": snap["dead_letters"],
                "stages": snap["stages"],
            }
            log.info(json.dumps(line))
            last, last_t = snap, now
