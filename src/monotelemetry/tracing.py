from opentelemetry.sdk.trace import SpanProcessor
from opentelemetry.trace import NonRecordingSpan, use_span

from ._core import _activate, _delivering, _emit, context


def _source(span, attributes):
    scope = span.instrumentation_scope
    source = {"component": scope.name} if scope else {}
    if attributes:
        path = attributes.get("code.file.path") or attributes.get("code.filepath")
        line = attributes.get("code.line.number") or attributes.get("code.lineno")
        if path and isinstance(line, int):
            source["location"] = f"{path}:{line}"
    return source


def _body(span) -> dict[str, object]:
    body: dict[str, object] = {"span_name": span.name, "kind": span.kind.name.lower()}
    if span.parent and span.parent.is_valid:
        body["parent_span_id"] = f"{span.parent.span_id:016x}"
    return body


class SpanEventProcessor(SpanProcessor):
    def __init__(self):
        self._contexts = {}

    def on_start(self, span, parent_context=None):
        if _delivering.get():
            return
        identity = span.get_span_context()
        fields = context()
        fields.setdefault("trace_id", f"{identity.trace_id:032x}")
        fields.setdefault("span_id", f"{identity.span_id:016x}")
        self._contexts[identity.trace_id, identity.span_id] = fields
        with _activate(fields), use_span(NonRecordingSpan(identity)):
            _emit("span.started", _body(span), _source(span, span.attributes), span.start_time)

    def on_end(self, span):
        identity = span.get_span_context()
        if identity is None:
            return
        fields = self._contexts.pop((identity.trace_id, identity.span_id), None)
        if fields is None:
            return
        with _activate(fields), use_span(NonRecordingSpan(identity)):
            for item in span.events:
                body = dict(item.attributes or {})
                _emit(item.name, body, _source(span, body), item.timestamp)
            body = _body(span)
            body["status"] = span.status.status_code.name.lower()
            if span.status.description:
                body["status_message"] = span.status.description
            body["attributes"] = dict(span.attributes or {})
            if span.links:
                body["links"] = [
                    {
                        "trace_id": f"{link.context.trace_id:032x}",
                        "span_id": f"{link.context.span_id:016x}",
                        "attributes": dict(link.attributes or {}),
                    }
                    for link in span.links
                ]
            _emit("span.ended", body, _source(span, span.attributes), span.end_time)

    def shutdown(self):
        self._contexts.clear()
