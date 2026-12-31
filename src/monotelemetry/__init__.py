"""Record application events with shared IDs and an explicit destination."""

from typing import TYPE_CHECKING

from ._core import (
    Emitter,
    Event,
    FilterSink,
    MapSink,
    MultiSink,
    context,
    event,
    init,
    scope,
)
from ._json import JSONSink
from ._logging import LoggingHandler
from ._terminal import TerminalSink

if TYPE_CHECKING:
    from ._propagation import Propagation, TraceIdSink


def __getattr__(name: str):
    if name in ("Propagation", "TraceIdSink"):
        from . import _propagation

        return getattr(_propagation, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "Emitter",
    "Event",
    "FilterSink",
    "JSONSink",
    "LoggingHandler",
    "MapSink",
    "MultiSink",
    "Propagation",
    "TerminalSink",
    "TraceIdSink",
    "context",
    "event",
    "init",
    "scope",
]
