"""Public plugin SDK -- the only module a plugin needs to import.

    from pipeline_engine.sdk import Processor, PluginConfig, Record, Emit, Field

Everything exported here is a stable contract; kernel internals are not.
"""

from pydantic import Field, field_validator, model_validator

from .fieldpath import MISSING, CopyOnWrite, get_path, split_path
from .kernel.context import PluginContext
from .kernel.contracts import Emit, Plugin, PluginConfig, Processor, Sink, Source
from .kernel.errors import FatalPluginError, RecordError
from .kernel.record import Record, iso_utc

__all__ = [
    "MISSING",
    "CopyOnWrite",
    "Emit",
    "FatalPluginError",
    "Field",
    "Plugin",
    "PluginConfig",
    "PluginContext",
    "Processor",
    "Record",
    "RecordError",
    "Sink",
    "Source",
    "field_validator",
    "get_path",
    "iso_utc",
    "model_validator",
    "split_path",
]
