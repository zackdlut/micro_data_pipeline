"""The domain-agnostic data record that flows between plugins."""

from __future__ import annotations

import itertools
import os
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

_RUN_ID = f"{os.getpid():x}{int(time.time()) & 0xFFFF:04x}"
_sequence = itertools.count()


def new_trace_id() -> str:
    """Cheap, process-unique trace id (no uuid generation on the hot path)."""
    return f"{_RUN_ID}-{next(_sequence)}"


def iso_utc(ts: float | None = None) -> str:
    """Format an epoch timestamp as ISO-8601 UTC with millisecond precision."""
    dt = datetime.fromtimestamp(time.time() if ts is None else ts, UTC)
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(slots=True)
class Record:
    """A structured key/value payload plus kernel-level metadata.

    ``data`` is owned by plugins; the kernel never inspects it. Treat the input
    record as read-only inside plugins and emit new records via :meth:`derive`
    (or plain dicts), so the dead-letter sink always receives the original data.
    """

    data: dict[str, Any]
    trace_id: str = field(default_factory=new_trace_id)
    ingested_at: float = field(default_factory=time.time)
    source: str = ""

    def derive(self, data: dict[str, Any]) -> Record:
        """Create a new record with ``data`` that keeps this record's lineage."""
        return Record(data, self.trace_id, self.ingested_at, self.source)

    def meta(self) -> dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "ingested_at": iso_utc(self.ingested_at),
            "source": self.source,
        }
