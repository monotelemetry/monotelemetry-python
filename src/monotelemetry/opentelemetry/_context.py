from .._core import Event, Sink, _delivering, _emit, _Source, _Wrapper, context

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


def _with_span_ids(fields: dict[str, str], trace: tuple[int, int, int]) -> dict[str, str]:
    if "trace_id" in fields and "span_id" in fields:
        return fields
    trace_id = f"{trace[0]:032x}"
    span_id = f"{trace[1]:016x}"
    if fields.get("trace_id", trace_id) != trace_id or fields.get("span_id", span_id) != span_id:
        return fields
    return {"trace_id": trace_id, "span_id": span_id, **fields}


def _capture(emitter, name, body, source, timestamp_ns, *, span):
    fields = context()
    if span and span.is_valid:
        source.trace = span.trace_id, span.span_id, span.trace_flags
        fields = _with_span_ids(fields, source.trace)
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


def _enrich(event: Event) -> Event:
    source = event["source"]
    trace = _trace(source)
    if isinstance(source, _Source) and not isinstance(source, _CapturedSource):
        captured = _CapturedSource(source)
        captured.observed_ns = source.observed_ns
        captured.trace = trace
        source = captured
    fields = event["context"]
    if trace:
        fields = _with_span_ids(fields, trace)
    if fields is not event["context"] or source is not event["source"]:
        event = {**event, "source": source, "context": fields}
    return event


class SpanContextSink(_Wrapper):
    """Fill missing trace_id and span_id from the active OpenTelemetry span.

    If either ID conflicts or the span is invalid, both fields stay unchanged.

    >>> import monotelemetry as mtel
    >>> from opentelemetry.sdk.trace import TracerProvider
    >>> events = []
    >>> from monotelemetry.opentelemetry import SpanContextSink
    >>> provider = TracerProvider()
    >>> with provider.get_tracer("uploads").start_as_current_span("index"):
    ...     with mtel.Emitter(sink=SpanContextSink(events.append)) as app:
    ...         app.event("file.indexed")
    >>> sorted(events[0]["context"])
    ['span_id', 'trace_id']
    >>> provider.shutdown()
    """

    def _deliver(self, sink: Sink, event: Event) -> None:
        sink(_enrich(event))
