"""Plugin contracts enforced by the microkernel.

Every plugin goes through the same lifecycle, driven exclusively by the kernel:

1. Validate  -- ``Config`` (a pydantic model) parses the ``params`` mapping.
2. Init      -- ``setup()`` opens resources before any record flows.
3. Stream    -- ``Source.read()`` / ``Processor.process()`` / ``Sink.write()``.
4. Flush     -- ``Processor.flush()`` / ``Sink.flush()`` once the stream ended.
5. Teardown  -- ``teardown()`` releases resources.

The kernel never calls two methods of the same plugin instance concurrently.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import BaseModel, ConfigDict

from .record import Record

if TYPE_CHECKING:
    from .context import PluginContext

PluginType = Literal["source", "processor", "sink"]

Emit = Callable[[Record | dict[str, Any]], Awaitable[None]]
"""Hand a record to the next stage. Always ``await`` it: that is how backpressure works."""


class PluginConfig(BaseModel):
    """Base class for plugin parameter models. Unknown keys are rejected."""

    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)


class Plugin:
    """Common base of all plugins. Subclass :class:`Source`, :class:`Processor` or :class:`Sink`."""

    plugin_id: ClassVar[str] = ""
    plugin_type: ClassVar[PluginType]
    Config: ClassVar[type[PluginConfig]] = PluginConfig

    def __init__(self, config: PluginConfig, ctx: PluginContext) -> None:
        self.config = config
        self.ctx = ctx

    @classmethod
    def description(cls) -> str:
        doc = (cls.__doc__ or "").strip()
        return doc.splitlines()[0] if doc else ""

    async def setup(self) -> None:
        """Init phase: open files, connections, compile patterns. Raise to abort startup."""

    async def teardown(self) -> None:
        """Release every resource acquired in ``setup()``. Called exactly once."""


class Source(Plugin):
    """Produces records. 0 -> 1 cardinality."""

    plugin_type: ClassVar[PluginType] = "source"

    def read(self) -> AsyncIterator[Record | dict[str, Any]]:
        """Return an async iterator (write it as an ``async def`` with ``yield``).

        The kernel pulls lazily: the next item is requested only when downstream
        has capacity, so never read ahead into an unbounded buffer.
        """
        raise NotImplementedError


class Processor(Plugin):
    """Transforms records. Emits 0..N records per input; may buffer state (N -> 1)."""

    plugin_type: ClassVar[PluginType] = "processor"

    tick_interval: float | None = None
    """If set (seconds), the kernel calls ``on_tick()`` at roughly this interval."""

    async def process(self, record: Record, emit: Emit) -> None:
        """Handle one record and ``await emit(...)`` zero or more times."""
        raise NotImplementedError

    async def on_tick(self, emit: Emit) -> None:
        """Time-driven hook (e.g. window timeouts). Only used when ``tick_interval`` is set."""

    async def flush(self, emit: Emit) -> None:
        """End of stream: emit any buffered/partial state. Called before ``teardown()``."""


class Sink(Plugin):
    """Consumes records. 1 -> 0 cardinality."""

    plugin_type: ClassVar[PluginType] = "sink"

    async def write(self, record: Record) -> None:
        """Persist or forward one record. Raise to dead-letter it."""
        raise NotImplementedError

    async def flush(self) -> None:
        """End of stream: push buffered output to the underlying resource."""


BASE_CLASSES: dict[str, type[Plugin]] = {
    "source": Source,
    "processor": Processor,
    "sink": Sink,
}
