import atexit
import logging
import os
from collections.abc import Mapping
from contextlib import AbstractContextManager
from datetime import datetime
from importlib.util import find_spec
from urllib.parse import urlsplit

from opentelemetry.attributes import BoundedAttributes
from opentelemetry.context import Context
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceResponse
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.util.instrumentation import InstrumentationScope
from opentelemetry.trace import (
    INVALID_SPAN,
    NonRecordingSpan,
    SpanContext,
    TraceFlags,
    set_span_in_context,
)
from opentelemetry.util.re import parse_env_headers
from opentelemetry.util.types import AnyValue
from requests import Session

from ._core import Event, _delivering, _Source
from .logging import _LogBody

if find_spec("opentelemetry.logs") is not None:
    from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
    from opentelemetry.logs import LogRecord, SeverityNumber
    from opentelemetry.sdk.logs import LogRecordLimits, ReadWriteLogRecord
    from opentelemetry.sdk.logs.export import BatchLogRecordProcessor, LogRecordExportResult
else:
    from opentelemetry._logs import LogRecord, SeverityNumber
    from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
    from opentelemetry.sdk._logs import LogRecordLimits, ReadWriteLogRecord
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, LogRecordExportResult

_NO_SPAN = set_span_in_context(INVALID_SPAN, Context())
_RESOURCE_KEYS = {
    "service": "service.name",
    "version": "service.version",
    "instance_id": "service.instance.id",
    "env": "deployment.environment.name",
    "region": "cloud.region",
    "zone": "cloud.availability_zone",
    "host": "host.name",
    "process_id": "process.pid",
    "cluster": "k8s.cluster.name",
    "namespace": "k8s.namespace.name",
    "pod": "k8s.pod.name",
    "container": "k8s.container.name",
}


def _field(value: object) -> AnyValue:
    if isinstance(value, int) and not -(2**63) <= value < 2**63:
        return str(value)
    if isinstance(value, Mapping):
        return {str(k): _field(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_field(v) for v in value]
    if value is None or isinstance(value, (str, int, float, bytes)):
        return value
    return str(value)


def _positive_int(value: object) -> int | None:
    if isinstance(value, str) and len(value) <= 19 and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is int and 0 < value < 2**63:
        return value
    return None


def _resource(source, remaining):
    schema = ""
    resource = {}
    if isinstance(source, _Source) and source.resource:
        schema, attributes = source.resource
        resource.update(attributes)
    for key, mapped in _RESOURCE_KEYS.items():
        for candidate in (mapped, key):
            value = source.get(candidate)
            if mapped == "process.pid":
                value = _positive_int(value)
                if value is None:
                    continue
            elif not isinstance(value, str) or not value.strip():
                continue
            elif candidate == "env" and value == "prod":
                value = "production"
            current = resource.get(mapped)
            if current is None or (
                mapped == "service.name" and str(current).partition(":")[0] == "unknown_service"
            ):
                resource[mapped] = value
            if resource[mapped] == value:
                del remaining[candidate]
    return Resource(resource, schema_url=schema)


def _encode(event: Event):
    source = event["source"]
    origin = source if isinstance(source, _Source) else None
    original = event["body"]
    body = original.copy()
    local = source.copy()
    resource = _resource(source, local)
    fields = event["context"].copy()
    attrs: dict[str, object] = {
        "body": body,
        "source": local,
        "context": fields,
    }
    component = source.get("component")
    if origin is not None and origin.scope:
        scope = InstrumentationScope(*origin.scope)
    elif isinstance(original, _LogBody) and isinstance(component, str) and component:
        scope = InstrumentationScope(component)
    else:
        scope = InstrumentationScope("monotelemetry")
    if (
        isinstance(original, _LogBody) or (origin is not None and origin.scope)
    ) and component == scope.name:
        local.pop("component", None)

    severity = None
    text = None
    content = event["name"]
    if isinstance(original, _LogBody):
        level = body.get("levelno")
        label = body.get("levelname")
        if level == 5 and label == "TRACE":
            severity = SeverityNumber.TRACE
        elif type(level) is int and level >= logging.DEBUG:
            band, step = divmod(level, 10)
            severity = SeverityNumber(min(band * 4 + min(step + 1, 4), 24))
        if severity is not None:
            del body["levelno"]
        if isinstance(label, str):
            text = body.pop("levelname")
        if isinstance(body.get("message"), str):
            content = body.pop("message")
        if original.function and not original.function.startswith("<"):
            attrs["code.function.name"] = original.function
        if isinstance(body.get("stack_info"), str):
            attrs["code.stacktrace"] = body.pop("stack_info")
        if isinstance(body.get("exc_text"), str):
            attrs["exception.stacktrace"] = body.pop("exc_text")
        if original.has_exception:
            for key, mapped in (
                ("exc_type", "exception.type"),
                ("exc_message", "exception.message"),
            ):
                if isinstance(body.get(key), str):
                    attrs[mapped] = body.pop(key)
    if origin is not None and origin.span_event is not None:
        extra = body if origin.span_event else body.get("attributes")
        if isinstance(extra, Mapping):
            remaining = {}
            for key, value in extra.items():
                if key and key not in attrs:
                    attrs[key] = value
                else:
                    remaining[key] = value
            if origin.span_event:
                attrs["body"] = remaining
            elif remaining:
                body["attributes"] = remaining
            else:
                body.pop("attributes", None)
        if (
            not origin.span_event
            and origin.dropped_attributes
            and body.get("dropped_attributes_count") == origin.dropped_attributes
        ):
            del body["dropped_attributes_count"]
    location = source.get("location")
    if isinstance(location, str):
        path, _, line = location.rpartition(":")
        _, colon, suffix = path.rpartition(":")
        ambiguous = colon and (not suffix or suffix.isdecimal())
        if path.strip() and not ambiguous and (number := _positive_int(line)):
            if isinstance(original, _LogBody) and original.pathname:
                path = original.pathname
            attrs.setdefault("code.file.path", path)
            attrs.setdefault("code.line.number", number)
            if attrs["code.file.path"] == path and attrs["code.line.number"] == number:
                del local["location"]
                if attrs.get("code.filepath") == path:
                    del attrs["code.filepath"]
                if type(attrs.get("code.lineno")) is int and attrs["code.lineno"] == number:
                    del attrs["code.lineno"]

    instant = event["time"]
    if instant.endswith(("Z", "z")):
        instant = instant[:-1] + "+00:00"
    whole, _, fraction = instant[:-6].partition(".")
    timestamp = datetime.fromisoformat(whole + instant[-6:])
    context = _NO_SPAN
    if origin is not None and origin.trace:
        trace_id, span_id, flags = origin.trace
        span = NonRecordingSpan(SpanContext(trace_id, span_id, False, TraceFlags(flags)))
        context = set_span_in_context(span, Context())
        if fields.get("trace_id") == f"{trace_id:032x}":
            del fields["trace_id"]
        if fields.get("span_id") == f"{span_id:016x}":
            del fields["span_id"]
    record = LogRecord(
        context=context,
        timestamp=int(timestamp.timestamp()) * 1_000_000_000 + int(fraction[:9].ljust(9, "0")),
        observed_timestamp=origin.observed_ns if origin is not None else None,
        event_name=event["name"],
        severity_number=severity,
        severity_text=text,
        body=content,
        attributes={key: _field(value) for key, value in attrs.items()},
    )
    limits = LogRecordLimits(max_log_record_attributes=len(attrs))
    entry = ReadWriteLogRecord(record, resource, scope, limits)
    if (
        origin is not None
        and origin.dropped_attributes
        and isinstance(record.attributes, BoundedAttributes)
    ):
        record.attributes.dropped += origin.dropped_attributes
    return entry


class _Exporter(OTLPLogExporter):
    def __init__(self, endpoint, headers, explicit):
        self.dropped = 0
        session = Session()
        session.trust_env = False
        session.hooks["response"].append(self._acknowledge)
        if explicit:
            inherited = parse_env_headers(
                os.getenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS")
                or os.getenv("OTEL_EXPORTER_OTLP_HEADERS", ""),
                liberal=True,
            )
            remove = {k.lower() for k in inherited} - {k.lower() for k in headers or {}}

            def strip_inherited(request):
                for key in remove:
                    request.headers.pop(key, None)
                return request

            session.auth = strip_inherited
        super().__init__(endpoint=endpoint, headers=headers, session=session)

    def _acknowledge(self, response, **kwargs):
        if response.status_code == 200 and response.content:
            ack = ExportLogsServiceResponse.FromString(response.content)
            self.dropped += ack.partial_success.rejected_log_records

    def export(self, batch):
        token = _delivering.set(True)
        try:
            result = super().export(batch)
            if result == LogRecordExportResult.FAILURE:
                self.dropped += len(batch)
            return result
        finally:
            _delivering.reset(token)


class OTLP(AbstractContextManager):
    def __init__(self, endpoint: str | None = None, *, headers=None):
        explicit = endpoint is not None
        logs_url = os.getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT")
        if endpoint is None:
            endpoint = (
                logs_url or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT") or "http://localhost:4318"
            )
        url = urlsplit(endpoint if "://" in endpoint else f"http://{endpoint}")
        if url.scheme not in {"http", "https"} or not url.hostname:
            raise ValueError("Expected an HTTP OTLP endpoint")
        if (explicit and url.path in ("", "/")) or (not explicit and not logs_url):
            url = url._replace(path=url.path.rstrip("/") + "/v1/logs")
        self._exporter = _Exporter(url.geturl(), headers, explicit)
        self._processor = BatchLogRecordProcessor(self._exporter)
        self._closed = False
        atexit.register(self.close)

    @property
    def dropped(self) -> int:
        return self._exporter.dropped

    def __call__(self, event: Event) -> None:
        if self._closed:
            self._exporter.dropped += 1
            return
        self._processor.on_emit(_encode(event))

    def flush(self, timeout_millis: int = 30000) -> bool:
        return self._processor.force_flush(timeout_millis)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        atexit.unregister(self.close)
        self._processor.shutdown()

    def __exit__(self, *exc) -> None:
        self.close()
