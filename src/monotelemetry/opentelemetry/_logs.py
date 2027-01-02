import logging
from collections.abc import Callable, Mapping
from datetime import datetime
from importlib.util import find_spec
from typing import cast

from opentelemetry.attributes import BoundedAttributes
from opentelemetry.context import _SUPPRESS_INSTRUMENTATION_KEY, Context, get_value
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.util.instrumentation import InstrumentationScope
from opentelemetry.trace import (
    INVALID_SPAN,
    NonRecordingSpan,
    SpanContext,
    TraceFlags,
    set_span_in_context,
)
from opentelemetry.util.types import AnyValue

from .._core import Event, _warn
from ..tracecontext import _span_record
from ._context import _trace

if find_spec("opentelemetry.logs") is not None:
    from opentelemetry.logs import LogRecord, SeverityNumber
    from opentelemetry.sdk.logs import (
        LoggerProvider,
        LogRecordLimits,
        LogRecordProcessor,
        ReadWriteLogRecord,
    )
else:
    from opentelemetry._logs import LogRecord, SeverityNumber
    from opentelemetry.sdk._logs import (
        LoggerProvider,
        LogRecordLimits,
        LogRecordProcessor,
        ReadWriteLogRecord,
    )

_NO_SPAN = set_span_in_context(INVALID_SPAN, Context())
_EXCEPTION_KEYS = {
    "exc_text": "exception.stacktrace",
    "exc_type": "exception.type",
    "exc_message": "exception.message",
}
_RESOURCE_KEYS = {
    "service": "service.name",
    "service_version": "service.version",
    "service_instance_id": "service.instance.id",
    "environment": "deployment.environment.name",
    "cloud_region": "cloud.region",
    "cloud_availability_zone": "cloud.availability_zone",
    "host": "host.name",
    "process_id": "process.pid",
    "k8s_cluster": "k8s.cluster.name",
    "k8s_namespace": "k8s.namespace.name",
    "k8s_pod": "k8s.pod.name",
    "k8s_container": "k8s.container.name",
}


def _field(value: object, parents: tuple[int, ...] = ()) -> AnyValue:
    if isinstance(value, int) and not -(2**63) <= value < 2**63:
        return str(value)
    if value is None or isinstance(value, (str, int, float, bytes)):
        return value
    if id(value) in parents:
        raise ValueError("Circular reference detected")
    if isinstance(value, Mapping):
        path = (*parents, id(value))
        return {str(k): _field(v, path) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        path = (*parents, id(value))
        return [_field(v, path) for v in value]
    return str(value)


def _positive_int(value: object) -> int | None:
    if isinstance(value, str) and len(value) <= 19 and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is int and 0 < value < 2**63:
        return value
    return None


def _resource(source, remaining, captured):
    schema = ""
    resource = {}
    if captured and isinstance(source.get("resource"), dict):
        resource.update(remaining.pop("resource"))
        if isinstance(source.get("resource_schema_url"), str):
            schema = remaining.pop("resource_schema_url")
    for key, mapped in _RESOURCE_KEYS.items():
        for candidate in (mapped, key):
            value = source.get(candidate)
            if mapped == "process.pid":
                value = _positive_int(value)
                if value is None:
                    continue
            elif not isinstance(value, str) or not value.strip():
                continue
            current = resource.get(mapped)
            if current is None or (
                mapped == "service.name" and str(current).partition(":")[0] == "unknown_service"
            ):
                resource[mapped] = value
            if resource[mapped] == value:
                del remaining[candidate]
    return Resource(resource, schema_url=schema)


def _encode(event: Event, resource: Resource | None):
    source = event["source"]
    body = event["body"].copy()
    local = source.copy()
    is_span = _span_record(event)
    dropped = 0
    if is_span:
        count = body.get("dropped_attributes_count")
        if type(count) is int and count > 0:
            dropped = body.pop("dropped_attributes_count")
    if resource is None:
        resource = _resource(source, local, is_span)
    fields = event["context"].copy()
    attrs: dict[str, object] = {}
    component = source.get("component")
    if isinstance(component, str) and component and is_span:
        scope = InstrumentationScope(
            local.pop("component"),
            local.pop("scope_version", None)
            if isinstance(local.get("scope_version"), str)
            else None,
            local.pop("scope_schema_url", None)
            if isinstance(local.get("scope_schema_url"), str)
            else None,
            local.pop("scope_attributes", None)
            if isinstance(local.get("scope_attributes"), dict)
            else None,
        )
    elif (
        isinstance(component, str)
        and component
        and any(k in body for k in ("message", "levelno", "levelname"))
    ):
        scope = InstrumentationScope(local.pop("component"))
    else:
        scope = InstrumentationScope("monotelemetry")

    severity = None
    text = None
    content = event["name"]
    level = body.get("levelno")
    label = body.get("levelname")
    if level == 5 and label == "TRACE":
        severity = SeverityNumber.TRACE
    elif type(level) is int and level >= logging.DEBUG:
        band, step = divmod(level, 10)
        severity = SeverityNumber(min(band * 4 + min(step + 1, 4), 24))
    if severity is not None:
        del body["levelno"]
    if isinstance(label, str) and (
        severity is not None or label in logging.getLevelNamesMapping() or label == "TRACE"
    ):
        text = body.pop("levelname")
    if isinstance(body.get("message"), str):
        content = body.pop("message")
    if isinstance(local.get("function"), str):
        attrs["code.function.name"] = local.pop("function")
    if isinstance(body.get("stack_info"), str):
        attrs["code.stacktrace"] = body.pop("stack_info")
    if isinstance(body.get("exc_text"), str):
        for key, mapped in _EXCEPTION_KEYS.items():
            if isinstance(body.get(key), str):
                attrs[mapped] = body.pop(key)
    elif isinstance(error := body.get("error"), Mapping) and all(
        isinstance(error.get(key), str) for key in _EXCEPTION_KEYS
    ):
        remaining = dict(body.pop("error"))
        for key, mapped in _EXCEPTION_KEYS.items():
            attrs[mapped] = remaining.pop(key)
        if remaining:
            body["error"] = remaining
    if is_span:
        extra = body.get("attributes")
        if isinstance(extra, Mapping):
            remaining = {}
            for key, value in extra.items():
                prefix, _, field = key.partition(".")
                if (
                    key not in {"", "body", "source", "context", "body.attributes"}
                    and not (prefix == "body" and field in body)
                    and not (prefix == "source" and field in local)
                    and not (prefix == "context" and field in fields)
                ):
                    attrs[key] = value
                else:
                    remaining[key] = value
            if remaining:
                body["attributes"] = remaining
            else:
                body.pop("attributes", None)
    location = source.get("code_location")
    if isinstance(location, str):
        path, _, line = location.rpartition(":")
        _, colon, suffix = path.rpartition(":")
        ambiguous = colon and (not suffix or suffix.isdecimal())
        if path.strip() and not ambiguous and (number := _positive_int(line)):
            attrs.setdefault("code.file.path", path)
            attrs.setdefault("code.line.number", number)
            if attrs["code.file.path"] == path and attrs["code.line.number"] == number:
                del local["code_location"]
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
    if identity := _trace(event, is_span):
        trace_id, span_id, flags = identity
        if is_span:
            raw = body.get("trace_flags")
            if type(raw) is int and 0 <= raw <= 255:
                flags = body.pop("trace_flags")
        span = NonRecordingSpan(SpanContext(trace_id, span_id, False, TraceFlags(flags)))
        context = set_span_in_context(span, Context())
        if fields.get("trace_id") == f"{trace_id:032x}":
            del fields["trace_id"]
        if fields.get("span_id") == f"{span_id:016x}":
            del fields["span_id"]
    for group, values in (("body", body), ("source", local), ("context", fields)):
        for key, value in values.items():
            attrs.setdefault(f"{group}.{key}", value)
    nanos = int(timestamp.timestamp()) * 1_000_000_000 + int(fraction[:9].ljust(9, "0"))
    attributes: dict[str, AnyValue] = {}
    for key, value in attrs.items():
        try:
            attributes[key] = _field(value)
        except Exception as error:
            if isinstance(error, RecursionError):
                raise
            _warn("OpenTelemetrySink could not encode a field, using null")
            attributes[key] = None
    record = LogRecord(
        context=context,
        timestamp=nanos,
        observed_timestamp=nanos,
        event_name=event["name"],
        severity_number=severity,
        severity_text=text,
        body=content,
        attributes=attributes,
    )
    limits = LogRecordLimits(max_log_record_attributes=len(attrs))
    entry = ReadWriteLogRecord(record, resource, scope, limits)
    if dropped and isinstance(record.attributes, BoundedAttributes):
        record.attributes.dropped += dropped
    return entry, scope


class OpenTelemetrySink:
    """Export events to an OpenTelemetry log provider or processor.

    A valid pair of context IDs takes precedence over the active span.
    Partial or invalid IDs stay as attributes without a trace link.
    """

    def __init__(self, provider: LoggerProvider):
        """Use an existing provider and its configured resource. The caller owns provider shutdown.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.opentelemetry import OpenTelemetrySink
        >>> from opentelemetry.sdk.logs import LoggerProvider
        >>> provider = LoggerProvider()
        >>> sink = OpenTelemetrySink(provider)
        >>> with mtel.Emitter(sink=sink) as app:
        ...     app.event("file.uploaded")
        >>> provider.shutdown()
        """
        self._provider = provider
        self._resource: Resource | None = provider.resource
        self._processor: LogRecordProcessor | None = None

    @classmethod
    def from_processor(cls, processor: LogRecordProcessor) -> "OpenTelemetrySink":
        """Derive log resources from event source fields. Shut down the processor after closing the emitter.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.opentelemetry import OpenTelemetrySink
        >>> from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor
        >>> exporter = InMemoryLogRecordExporter()
        >>> processor = SimpleLogRecordProcessor(exporter)
        >>> sink = OpenTelemetrySink.from_processor(processor)
        >>> with mtel.Emitter("uploads", sink=sink) as app:
        ...     app.event("file.uploaded")
        >>> len(exporter.get_finished_logs())
        1
        >>> processor.shutdown()
        """
        provider = LoggerProvider(resource=Resource({}), shutdown_on_exit=False)
        provider.add_log_record_processor(processor)
        sink = cls(provider)
        sink._resource = None
        sink._processor = processor
        return sink

    def flush(self) -> None:
        """Force a processor flush. Both Emitter.flush() and Emitter.close() call this method.

        Shut down the processor separately. If you supplied a logger provider instead,
        flush and shut down that provider yourself.

        >>> from monotelemetry.opentelemetry import OpenTelemetrySink
        >>> from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor
        >>> exporter = InMemoryLogRecordExporter()
        >>> processor = SimpleLogRecordProcessor(exporter)
        >>> sink = OpenTelemetrySink.from_processor(processor)
        >>> sink.flush()
        >>> processor.shutdown()
        """
        if self._processor is not None and not self._processor.force_flush():
            _warn("OpenTelemetrySink could not flush pending logs")

    def enabled(self, name: str) -> bool:
        """Accept events unless OpenTelemetry has suppressed instrumentation.

        >>> from monotelemetry.opentelemetry import OpenTelemetrySink
        >>> from opentelemetry.sdk.logs import LoggerProvider
        >>> provider = LoggerProvider()
        >>> sink = OpenTelemetrySink(provider)
        >>> sink.enabled("file.uploaded")
        True
        >>> provider.shutdown()
        """
        return not get_value(_SUPPRESS_INSTRUMENTATION_KEY)

    def __call__(self, event: Event) -> None:
        """Convert one record and emit it through the configured logger.

        >>> import monotelemetry as mtel
        >>> record = mtel.Event(time="2026-01-01T00:00:00Z", name="file.uploaded",
        ...                     body={}, source={}, context={})
        >>> from monotelemetry.opentelemetry import OpenTelemetrySink
        >>> from opentelemetry.sdk.logs import LoggerProvider
        >>> provider = LoggerProvider()
        >>> sink = OpenTelemetrySink(provider)
        >>> sink(record)
        >>> provider.shutdown()
        """
        if not self.enabled(event["name"]):
            return
        entry, scope = _encode(event, self._resource)
        logger = self._provider.get_logger(
            scope.name, scope.version, scope.schema_url, scope.attributes
        )
        emit = cast(Callable[[ReadWriteLogRecord], None], logger.emit)
        emit(entry)
