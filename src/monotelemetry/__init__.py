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
    from ._propagation import TraceIdSink, inject_headers, receive


def __getattr__(name: str):
    if name in ("TraceIdSink", "inject_headers", "receive"):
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
    "TerminalSink",
    "TraceIdSink",
    "context",
    "event",
    "init",
    "inject_headers",
    "receive",
    "scope",
]
