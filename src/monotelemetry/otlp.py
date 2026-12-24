import atexit
import logging
import os
import threading
from collections.abc import Mapping
from contextlib import AbstractContextManager
from datetime import datetime
from itertools import groupby
from queue import Empty, Full, Queue
from time import time_ns
from typing import ClassVar
from urllib.parse import unquote

import httpx
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.proto.common.v1.common_pb2 import (
    AnyValue,
    ArrayValue,
    InstrumentationScope,
    KeyValue,
    KeyValueList,
)
from opentelemetry.proto.logs.v1.logs_pb2 import (
    SEVERITY_NUMBER_FATAL4,
    SEVERITY_NUMBER_TRACE,
    LogRecord,
    SeverityNumber,
)
from opentelemetry.proto.resource.v1.resource_pb2 import Resource

from ._core import Event, _delivering, _Source
from .logging import _LogBody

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


def _value(value) -> AnyValue:
    if value is None:
        return AnyValue()
    if isinstance(value, bool):
        return AnyValue(bool_value=value)
    if isinstance(value, int) and -(2**63) <= value < 2**63:
        return AnyValue(int_value=value)
    if isinstance(value, float):
        return AnyValue(double_value=value)
    if isinstance(value, bytes):
        return AnyValue(bytes_value=value)
    if isinstance(value, Mapping):
        return AnyValue(kvlist_value=KeyValueList(values=_attributes(value)))
    if isinstance(value, (list, tuple)):
        return AnyValue(array_value=ArrayValue(values=[_value(v) for v in value]))
    return AnyValue(string_value=str(value))


def _attributes(fields):
    return [KeyValue(key=str(key), value=_value(value)) for key, value in fields.items()]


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
    return Resource(attributes=_attributes(resource)), schema


def _encode(event: Event):
    source = event["source"]
    origin = source if isinstance(source, _Source) else None
    body = event["body"]
    attrs: dict[str, object] = {
        "mtel.body": body,
        "mtel.source": source,
        "mtel.context": event["context"],
    }
    scope = InstrumentationScope(name="monotelemetry")
    schema = ""
    if origin is not None and origin.scope:
        name, version, schema, scope_attrs = origin.scope
        scope = InstrumentationScope(
            name=name, version=version, attributes=_attributes(scope_attrs)
        )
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
        scope.name = source.get("component") or "monotelemetry"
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
    record = LogRecord(
        time_unix_nano=int(timestamp.timestamp()) * 1_000_000_000 + int(fraction[:9].ljust(9, "0")),
        observed_time_unix_nano=origin.observed_ns if origin is not None else time_ns(),
        event_name=event["name"],
        attributes=_attributes(attrs),
        dropped_attributes_count=origin.dropped_attributes if origin is not None else 0,
    )
    if isinstance(body, _LogBody):
        level = body.get("levelno")
        label = body.get("levelname")
        if level == 5 and label == "TRACE":
            record.severity_number = SEVERITY_NUMBER_TRACE
        elif isinstance(level, int) and level >= logging.DEBUG:
            band, step = divmod(level, 10)
            number = min(band * 4 + min(step + 1, 4), SEVERITY_NUMBER_FATAL4)
            record.severity_number = SeverityNumber.ValueType(number)
        if isinstance(label, str):
            record.severity_text = label
        if isinstance(message := body.get("message"), str):
            record.body.string_value = message
    if origin is not None and origin.trace:
        trace_id, span_id, flags = origin.trace
        record.trace_id = trace_id.to_bytes(16, "big")
        record.span_id = span_id.to_bytes(8, "big")
        record.flags = flags & 0xFF
    return _resource(source), (scope, schema), record


class OTLP(AbstractContextManager):
    _live: ClassVar[set["OTLP"]] = set()

    def __init__(self, endpoint: str | None = None, *, headers=None):
        explicit = endpoint is not None
        logs_url = os.getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT")
        if endpoint is None:
            endpoint = (
                logs_url or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT") or "http://localhost:4318"
            )
            if headers is None:
                raw = os.getenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS") or os.getenv(
                    "OTEL_EXPORTER_OTLP_HEADERS", ""
                )
                headers = {}
                for pair in raw.split(","):
                    key, sep, value = pair.partition("=")
                    if sep and key.strip():
                        headers[key.strip()] = unquote(value.strip())
        url = httpx.URL(endpoint if "://" in endpoint else f"http://{endpoint}")
        if url.scheme not in {"http", "https"} or not url.host:
            raise ValueError("Expected an HTTP OTLP endpoint")
        if (explicit and url.path == "/") or (not explicit and not logs_url):
            url = url.copy_with(path=url.path.rstrip("/") + "/v1/logs")
        self._endpoint = url
        self._headers = httpx.Headers(headers)
        self._closed = False
        self._reset()
        self._live.add(self)
        atexit.register(self.close)

    def _reset(self):
        self._queue = Queue(maxsize=2048)
        self._lock = threading.Lock()
        self._worker: threading.Thread | None = None
        self.dropped = 0

    @classmethod
    def _after_fork(cls):
        for sink in cls._live:
            sink._reset()

    def __call__(self, event: Event) -> None:
        item = _encode(event)
        with self._lock:
            if self._closed:
                self.dropped += 1
                return
            if self._worker is None:
                self._client = httpx.Client(headers=self._headers, timeout=5, trust_env=False)
                self._worker = threading.Thread(target=self._run, name="monotelemetry", daemon=True)
                self._worker.start()
            try:
                self._queue.put_nowait(item)
            except Full:
                self.dropped += 1

    def flush(self) -> None:
        self._queue.join()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        atexit.unregister(self.close)
        self._live.discard(self)
        if self._worker is None:
            return
        self.flush()
        self._queue.put(None)
        self._worker.join()

    def __exit__(self, *exc) -> None:
        self.close()

    def _run(self) -> None:
        _delivering.set(True)
        while True:
            item = self._queue.get()
            if item is None:
                self._queue.task_done()
                self._client.close()
                return
            batch = [item]
            try:
                while len(batch) < 128:
                    batch.append(self._queue.get_nowait())
            except Empty:
                pass
            try:
                self._export(batch)
            except Exception:
                with self._lock:
                    self.dropped += len(batch)
                logging.getLogger(__name__).exception("Could not export %d log records", len(batch))
            finally:
                for _ in batch:
                    self._queue.task_done()

    def _export(self, batch) -> None:
        request = ExportLogsServiceRequest()
        for (resource, schema), group in groupby(batch, key=lambda row: row[0]):
            target = request.resource_logs.add(resource=resource, schema_url=schema)
            for (scope, scope_schema), items in groupby(group, key=lambda row: row[1]):
                stream = target.scope_logs.add(scope=scope, schema_url=scope_schema)
                stream.log_records.extend(item[2] for item in items)
        response = self._client.post(
            self._endpoint,
            content=request.SerializeToString(),
            headers={"content-type": "application/x-protobuf"},
        )
        response.raise_for_status()
        result = ExportLogsServiceResponse.FromString(response.content)
        with self._lock:
            self.dropped += result.partial_success.rejected_log_records


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=OTLP._after_fork)
