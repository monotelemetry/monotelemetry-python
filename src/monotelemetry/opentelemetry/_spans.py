from opentelemetry.sdk.trace import SpanProcessor

from .._core import _activate, _current_emitter, context
from ._context import _capture, _CapturedSource, _suppressed


def _source(span, attributes, *, event=False):
    scope = span.instrumentation_scope
    source = _CapturedSource()
    source.span_event = event
    source.dropped_attributes = getattr(span, "dropped_attributes", 0)
    if scope:
        source["component"] = scope.name
        source.scope = (
            scope.name,
            scope.version or "",
            scope.schema_url or "",
            dict(getattr(scope, "attributes", None) or {}),
        )
    if span.resource:
        source.resource = span.resource.schema_url or "", dict(span.resource.attributes)
    if attributes:
        path = attributes.get("code.file.path") or attributes.get("code.filepath")
        line = attributes.get("code.line.number") or attributes.get("code.lineno")
        if isinstance(path, str) and path.strip() and type(line) is int and line > 0:
            source["code_location"] = f"{path}:{line}"
    return source


def _body(span, identity) -> dict[str, object]:
    body: dict[str, object] = {
        "span_name": span.name,
        "kind": span.kind.name.lower(),
        "trace_flags": int(identity.trace_flags),
        "attributes": dict(span.attributes or {}),
    }
    if span.parent and span.parent.is_valid:
        body["parent_span_id"] = f"{span.parent.span_id:016x}"
        if span.parent.is_remote:
            body["parent_span_is_remote"] = True
    if identity.trace_state:
        body["trace_state"] = identity.trace_state.to_header()
    return body


class SpanEventProcessor(SpanProcessor):
    """Capture completed OpenTelemetry spans and their events using the emitter active at span start."""

    def __init__(self):
        """Register one processor on a tracer provider.

        >>> from opentelemetry.sdk.trace import TracerProvider
        >>> from monotelemetry.opentelemetry import SpanEventProcessor
        >>> provider = TracerProvider()
        >>> provider.add_span_processor(SpanEventProcessor())
        >>> provider.shutdown()
        """
        self._contexts = {}

    def on_start(self, span, parent_context=None):
        """Save the emitter and context for later delivery when a span starts.

        >>> import monotelemetry as mtel
        >>> from opentelemetry.sdk.trace import TracerProvider
        >>> events = []
        >>> from monotelemetry.opentelemetry import SpanEventProcessor
        >>> provider = TracerProvider()
        >>> provider.add_span_processor(SpanEventProcessor())
        >>> with mtel.init("uploads", sink=events.append):
        ...     with mtel.scope(file_id="F42"):
        ...         span = provider.get_tracer("uploads").start_span("index")
        ...     span.end()
        >>> events[0]["context"]["file_id"]
        'F42'
        >>> provider.shutdown()
        """
        emitter = _current_emitter()
        if emitter is None or _suppressed():
            return
        identity = span.get_span_context()
        self._contexts[identity.trace_id, identity.span_id] = (
            emitter,
            context(),
            _body(span, identity),
            _source(span, span.attributes),
            span.start_time,
        )

    def on_end(self, span):
        """Emit the start, span events and end together when the span finishes.

        >>> import monotelemetry as mtel
        >>> from opentelemetry.sdk.trace import TracerProvider
        >>> events = []
        >>> from monotelemetry.opentelemetry import SpanEventProcessor
        >>> provider = TracerProvider()
        >>> provider.add_span_processor(SpanEventProcessor())
        >>> with mtel.init("uploads", sink=events.append):
        ...     with provider.get_tracer("uploads").start_as_current_span("index") as span:
        ...         span.add_event("file.indexed")
        >>> [e["name"] for e in events]
        ['span.started', 'file.indexed', 'span.ended']
        >>> provider.shutdown()
        """
        identity = span.get_span_context()
        if identity is None:
            return
        captured = self._contexts.pop((identity.trace_id, identity.span_id), None)
        if captured is None:
            return
        emitter, fields, initial, origin, start = captured
        with _activate(fields):
            _capture(emitter, "span.started", initial, origin, start, span=identity)
            for item in span.events:
                attrs = dict(item.attributes or {})
                source = _source(span, attrs, event=True)
                source.dropped_attributes = getattr(item, "dropped_attributes", 0)
                _capture(emitter, item.name, attrs, source, item.timestamp, span=identity)
            body = _body(span, identity)
            if start is not None and span.end_time is not None and span.end_time >= start:
                body["duration_s"] = (span.end_time - start) / 1_000_000_000
            body["status"] = span.status.status_code.name.lower()
            if span.status.description:
                body["status_message"] = span.status.description
            for key in ("dropped_attributes", "dropped_events", "dropped_links"):
                if count := getattr(span, key, 0):
                    body[f"{key}_count"] = count
            if span.links:
                links = []
                for link in span.links:
                    entry = {
                        "trace_id": f"{link.context.trace_id:032x}",
                        "span_id": f"{link.context.span_id:016x}",
                        "trace_flags": int(link.context.trace_flags),
                        "attributes": dict(link.attributes or {}),
                    }
                    if link.context.is_remote:
                        entry["is_remote"] = True
                    if link.context.trace_state:
                        entry["trace_state"] = link.context.trace_state.to_header()
                    if count := getattr(link, "dropped_attributes", 0):
                        entry["dropped_attributes_count"] = count
                    links.append(entry)
                body["links"] = links
            _capture(
                emitter,
                "span.ended",
                body,
                _source(span, span.attributes),
                span.end_time,
                span=identity,
            )

    def shutdown(self):
        """Discard state for unfinished spans when the provider shuts down.

        >>> from opentelemetry.sdk.trace import TracerProvider
        >>> from monotelemetry.opentelemetry import SpanEventProcessor
        >>> provider = TracerProvider()
        >>> provider.add_span_processor(SpanEventProcessor())
        >>> provider.shutdown()
        """
        self._contexts.clear()
