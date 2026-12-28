"""Export events as OpenTelemetry logs or capture spans as events."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._context import TraceIdSink
    from ._logs import OpenTelemetrySink
    from ._spans import SpanEventProcessor

__all__ = ["OpenTelemetrySink", "SpanEventProcessor", "TraceIdSink"]


def __getattr__(name: str):
    if name == "TraceIdSink":
        from ._context import TraceIdSink

        return TraceIdSink
    if name == "OpenTelemetrySink":
        from ._logs import OpenTelemetrySink

        return OpenTelemetrySink
    if name == "SpanEventProcessor":
        from ._spans import SpanEventProcessor

        return SpanEventProcessor
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
