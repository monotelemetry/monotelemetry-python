from .._core import Event, Sink, _delivering, _emit, _Wrapper, context

try:
    from opentelemetry import context as otel_context
    from opentelemetry.trace import get_current_span
except ImportError:
    get_current_span = None
    otel_context = None


def _current_span():
    return get_current_span().get_span_context() if get_current_span else None


def _suppressed() -> bool:
    if _delivering.get():
        return True
    return otel_context is not None and bool(
        otel_context.get_value(otel_context._SUPPRESS_INSTRUMENTATION_KEY)
    )


def _with_span_ids(fields: dict[str, str], trace: tuple[int, int]) -> dict[str, str]:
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
        fields = _with_span_ids(fields, (span.trace_id, span.span_id))
    _emit(emitter, name, body, source, timestamp_ns, fields=fields)


def _span_record(event: Event) -> bool:
    body = event["body"]
    return (
        event["name"] == "span"
        and isinstance(body.get("span_name"), str)
        and isinstance(body.get("kind"), str)
    )


def _trace(event: Event, is_span: bool) -> tuple[int, int, int] | None:
    fields = event["context"]
    trace_id = fields.get("trace_id")
    span_id = fields.get("span_id")
    active = _current_span() if not is_span and _delivering.get() else None
    if "trace_id" not in fields and "span_id" not in fields:
        if active and active.is_valid:
            return active.trace_id, active.span_id, active.trace_flags
        return None
    if (
        not isinstance(trace_id, str)
        or not isinstance(span_id, str)
        or len(trace_id) != 32
        or len(span_id) != 16
        or any(c not in "0123456789abcdef" for c in trace_id + span_id)
    ):
        return None
    trace, span = int(trace_id, 16), int(span_id, 16)
    if not trace or not span:
        return None
    flags = 0
    if active and active.trace_id == trace and active.span_id == span:
        flags = active.trace_flags
    return trace, span, flags


def _enrich(event: Event) -> Event:
    if _span_record(event):
        return event
    span = _current_span()
    if not span or not span.is_valid:
        return event
    fields = _with_span_ids(event["context"], (span.trace_id, span.span_id))
    return event if fields is event["context"] else {**event, "context": fields}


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
