from .._core import Event, Sink, _delivering, _emit, _Source, _Wrapper, add_context, context

try:
    from opentelemetry import context as otel_context
    from opentelemetry.trace import get_current_span
except ImportError:
    get_current_span = None
    otel_context = None


class _CapturedSource(_Source):
    trace: tuple[int, int, int] | None = None
    resource: tuple[str, dict] | None = None
    scope: tuple[str, str, str, dict] | None = None
    span_event: bool | None = None
    dropped_attributes = 0


def _current_span():
    return get_current_span().get_span_context() if get_current_span else None


def _suppressed() -> bool:
    if _delivering.get():
        return True
    return otel_context is not None and bool(
        otel_context.get_value(otel_context._SUPPRESS_INSTRUMENTATION_KEY)
    )


def _capture(emitter, name, body, source, timestamp_ns, *, span):
    fields = context()
    if span and span.is_valid:
        source.trace = span.trace_id, span.span_id, span.trace_flags
        fields.setdefault("trace_id", f"{span.trace_id:032x}")
        fields.setdefault("span_id", f"{span.span_id:016x}")
    _emit(emitter, name, body, source, timestamp_ns, fields=fields)


def _trace(source) -> tuple[int, int, int] | None:
    if isinstance(source, _CapturedSource):
        return source.trace
    if isinstance(source, _Source) and not _delivering.get():
        return None
    span = _current_span()
    if span and span.is_valid:
        return span.trace_id, span.span_id, span.trace_flags
    return None


class TraceIdSink(_Wrapper):
    """Fill a missing trace_id from the active OpenTelemetry span.

    >>> import monotelemetry as mtel
    >>> from opentelemetry.sdk.trace import TracerProvider
    >>> events = []
    >>> from monotelemetry.opentelemetry import TraceIdSink
    >>> provider = TracerProvider()
    >>> with provider.get_tracer("uploads").start_as_current_span("index"):
    ...     with mtel.Emitter(sink=TraceIdSink(events.append)) as app:
    ...         app.event("file.indexed")
    >>> len(events[0]["context"]["trace_id"])
    32
    >>> provider.shutdown()
    """

    def _deliver(self, sink: Sink, event: Event) -> None:
        source = event["source"]
        trace = _trace(source)
        if isinstance(source, _Source) and not isinstance(source, _CapturedSource):
            captured = _CapturedSource(source)
            captured.observed_ns = source.observed_ns
            captured.trace = trace
            event = {**event, "source": captured}
        if trace:
            event = add_context(event, "trace_id", f"{trace[0]:032x}")
        sink(event)
