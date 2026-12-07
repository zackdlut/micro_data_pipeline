"""Error types shared by the kernel and plugins."""

from __future__ import annotations

from collections.abc import Iterable


class PipelineError(Exception):
    """Base class for kernel-level errors."""


class ConfigError(PipelineError):
    """Invalid configuration or topology, detected before any data flows.

    Carries every problem found so users can fix them all in one go.
    """

    def __init__(self, errors: str | Iterable[str], title: str = "Invalid pipeline configuration"):
        self.errors = [errors] if isinstance(errors, str) else list(errors)
        self.title = title
        super().__init__(self.render())

    def render(self) -> str:
        if len(self.errors) == 1:
            return f"{self.title}: {self.errors[0]}"
        lines = [f"{self.title} ({len(self.errors)} errors):"]
        lines.extend(f"  - {e}" for e in self.errors)
        return "\n".join(lines)


class PluginLoadError(ConfigError):
    """A plugin directory could not be imported or violates the plugin contract."""

    def __init__(self, errors: str | Iterable[str]):
        super().__init__(errors, title="Plugin loading failed")


class RecordError(Exception):
    """Raise from a plugin to reject the record currently being handled.

    The kernel routes the record to the dead-letter sink and keeps streaming.
    Any other ``Exception`` is treated the same way; ``RecordError`` simply
    signals an *expected* rejection, so no traceback is attached.
    """


class FatalPluginError(Exception):
    """Raise from a plugin when it can no longer operate (e.g. stdout closed).

    The kernel dead-letters the current record, then performs a graceful
    shutdown (drain, flush, teardown) and exits with a non-zero status.
    """
