"""Per-plugin runtime context: the only kernel services a plugin may use."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, TypeVar

from .errors import RecordError

if TYPE_CHECKING:
    from .deadletter import DeadLetterRouter

T = TypeVar("T")


@dataclass(slots=True)
class StageStats:
    received: int = 0
    emitted: int = 0
    dead_lettered: int = 0

    def as_dict(self) -> dict[str, int]:
        return {"in": self.received, "out": self.emitted, "dead_lettered": self.dead_lettered}


@dataclass(slots=True)
class StageInfo:
    """Identity of a plugin instance inside a pipeline."""

    stage: str  # "source", "processors[0]", "sink", "dead_letter"
    name: str  # user-facing instance name
    plugin_id: str
    stats: StageStats = field(default_factory=StageStats)

    def label(self) -> str:
        if self.name == self.plugin_id:
            return f"{self.stage} ({self.plugin_id})"
        return f"{self.stage} ({self.name}: {self.plugin_id})"


class PluginContext:
    """Kernel services exposed to a plugin instance as ``self.ctx``."""

    def __init__(
        self,
        info: StageInfo,
        router: DeadLetterRouter,
        stop_event: asyncio.Event,
    ) -> None:
        self._info = info
        self._router = router
        self._stop_event = stop_event
        self.logger = logging.getLogger(f"pipeline.plugin.{info.name}")

    @property
    def name(self) -> str:
        """Instance name (``name:`` in the config, defaults to the plugin id)."""
        return self._info.name

    @property
    def stage(self) -> str:
        return self._info.stage

    @property
    def stopping(self) -> bool:
        """True once a graceful shutdown was requested (signal, fatal error...)."""
        return self._stop_event.is_set()

    async def sleep(self, seconds: float) -> bool:
        """Sleep, waking early if shutdown is requested. Returns ``True`` if stopping."""
        if self._stop_event.is_set():
            return True
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.0, seconds))
        except TimeoutError:
            return False
        return True

    async def dead_letter(self, payload: Any, error: BaseException | str) -> None:
        """Route a rejected payload (e.g. an unparsable input line) to the dead-letter sink."""
        if isinstance(error, str):
            error = RecordError(error)
        await self._router.route(self._info, error, payload=payload)

    async def run_blocking(self, fn: Callable[..., T], *args: Any) -> T:
        """Run blocking I/O or CPU-heavy code in a worker thread."""
        return await asyncio.to_thread(fn, *args)
