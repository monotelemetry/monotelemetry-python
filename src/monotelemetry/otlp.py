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
    from opentelemetry.sdk.logs import ReadWriteLogRecord
    from opentelemetry.sdk.logs.export import BatchLogRecordProcessor, LogRecordExportResult
else:
    from opentelemetry._logs import LogRecord, SeverityNumber
    from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
    from opentelemetry.sdk._logs import ReadWriteLogRecord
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


def _positive_int(value: str) -> int | None:
    if len(value) <= 19 and value.isascii() and value.isdecimal():
        number = int(value)
        if 0 < number < 2**63:
            return number
    return None


def _resource(source):
    resource = {}
    for key, mapped in _RESOURCE_KEYS.items():
        value = source.get(mapped, source.get(key))
        if not value:
            continue
        if mapped == "process.pid":
            if pid := _positive_int(value):
                resource[mapped] = pid
        elif key == "env" and mapped not in source and value == "prod":
            resource[mapped] = "production"
        else:
            resource[mapped] = value
    schema = ""
    if isinstance(source, _Source) and source.resource:
        schema, attributes = source.resource
        for key, value in attributes.items():
            if (
                key == "service.name"
                and key in resource
                and str(value).partition(":")[0] == "unknown_service"
            ):
                continue
            resource[key] = value
    return Resource(resource, schema_url=schema)


def _encode(event: Event):
    source = event["source"]
    origin = source if isinstance(source, _Source) else None
    body = event["body"]
    attrs: dict[str, object] = {
        "mtel.body": body,
        "mtel.source": source,
        "mtel.context": event["context"],
    }
    level = body.get("levelno")
    label = body.get("levelname")
    message = body.get("message")
    log = isinstance(body, _LogBody) or (
        event["name"] == "log"
        and type(level) is int
        and isinstance(label, str)
        and isinstance(message, str)
    )
    if origin is not None and origin.scope:
        scope = InstrumentationScope(*origin.scope)
    else:
        component = source.get("component") if log else None
        scope = InstrumentationScope(component or "monotelemetry")
    if origin is not None and origin.span_event is not None:
        original = body if origin.span_event else body.get("attributes", {})
        if isinstance(original, Mapping):
            for key, value in original.items():
                attrs.setdefault(key, value)
    path, _, line = source.get("location", "").rpartition(":")
    _, colon, suffix = path.rpartition(":")
    ambiguous = colon and (not suffix or suffix.isdecimal())
    if path.strip() and not ambiguous and (number := _positive_int(line)):
        attrs.setdefault("code.file.path", path)
        attrs.setdefault("code.line.number", number)
    if isinstance(body, _LogBody):
        if body.pathname and "code.file.path" in attrs:
            attrs["code.file.path"] = body.pathname
        if body.function and not body.function.startswith("<"):
            attrs["code.function.name"] = body.function
        if isinstance(body.get("stack_info"), str):
            attrs["code.stacktrace"] = body["stack_info"]
        if body.has_exception:
            for key, mapped in (
                ("exc_type", "exception.type"),
                ("exc_message", "exception.message"),
                ("exception", "exception.stacktrace"),
            ):
                if isinstance(body.get(key), str):
                    attrs[mapped] = body[key]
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
    record = LogRecord(
        context=context,
        timestamp=int(timestamp.timestamp()) * 1_000_000_000 + int(fraction[:9].ljust(9, "0")),
        observed_timestamp=origin.observed_ns if origin is not None else None,
        event_name=event["name"],
        attributes={key: _field(value) for key, value in attrs.items()},
    )
    if log:
        if level == 5 and label == "TRACE":
            record.severity_number = SeverityNumber.TRACE
        elif isinstance(level, int) and level >= logging.DEBUG:
            band, step = divmod(level, 10)
            record.severity_number = SeverityNumber(min(band * 4 + min(step + 1, 4), 24))
        if isinstance(label, str):
            record.severity_text = label
        if isinstance(message, str):
            record.body = message
    entry = ReadWriteLogRecord(record, _resource(source), scope)
    if origin and origin.dropped_attributes and isinstance(record.attributes, BoundedAttributes):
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
