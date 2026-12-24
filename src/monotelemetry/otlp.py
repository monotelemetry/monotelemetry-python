import atexit
import logging
import os
import threading
from contextlib import AbstractContextManager
from datetime import datetime
from queue import Empty, Full, Queue
from typing import ClassVar

import httpx
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, ArrayValue, KeyValue, KeyValueList
from opentelemetry.proto.logs.v1.logs_pb2 import (
    SEVERITY_NUMBER_FATAL4,
    SEVERITY_NUMBER_TRACE,
    LogRecord,
    SeverityNumber,
)
from opentelemetry.trace import get_current_span

from ._core import Event, _delivering
from .logging import _LogBody

_RESOURCE_KEYS = {
    "service": "service.name",
    "version": "service.version",
    "instance_id": "service.instance.id",
    "env": "deployment.environment.name",
    "region": "cloud.region",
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
    if isinstance(value, dict):
        return AnyValue(kvlist_value=KeyValueList(values=_attributes(value)))
    if isinstance(value, (list, tuple)):
        return AnyValue(array_value=ArrayValue(values=[_value(v) for v in value]))
    return AnyValue(string_value=str(value))


def _attributes(fields):
    return [KeyValue(key=key, value=_value(value)) for key, value in fields.items()]


def _encode(event: Event):
    source = event["source"].copy()
    attrs: dict[str, object] = {
        "mtel.body": event["body"],
        "mtel.source": event["source"],
        "mtel.context": event["context"],
    }
    source.pop("component", None)
    if "location" in source:
        path, _, line = source.pop("location").rpartition(":")
        attrs["code.file.path"] = path
        attrs["code.line.number"] = int(line)
    for key, mapped in _RESOURCE_KEYS.items():
        if key in source and mapped not in source:
            source[mapped] = source.pop(key)
    resource = tuple(sorted(source.items()))
    whole, _, fraction = event["time"].removesuffix("Z").partition(".")
    timestamp = datetime.fromisoformat(whole + "+00:00")
    record = LogRecord(
        time_unix_nano=int(timestamp.timestamp()) * 1_000_000_000 + int(fraction.ljust(9, "0")),
        event_name=event["name"],
        attributes=_attributes(attrs),
    )
    body = event["body"]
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
    span = get_current_span().get_span_context()
    if span.is_valid:
        record.trace_id = span.trace_id.to_bytes(16, "big")
        record.span_id = span.span_id.to_bytes(8, "big")
        record.flags = span.trace_flags & 0xFF
    return resource, record


class OTLP(AbstractContextManager):
    _live: ClassVar[set["OTLP"]] = set()

    def __init__(self, endpoint: str | None = None, *, headers=None):
        endpoint = (
            endpoint
            or os.getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT")
            or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
            or "http://localhost:4318"
        )
        url = httpx.URL(endpoint if "://" in endpoint else f"http://{endpoint}")
        if url.scheme not in {"http", "https"} or not url.host:
            raise ValueError("Expected an HTTP OTLP endpoint")
        self._endpoint = url.copy_with(path="/v1/logs") if url.path == "/" else url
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
        groups = {}
        for source, record in batch:
            if source not in groups:
                group = request.resource_logs.add()
                group.resource.attributes.extend(_attributes(dict(source)))
                scope = group.scope_logs.add()
                scope.scope.name = "monotelemetry"
                groups[source] = scope.log_records
            groups[source].append(record)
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
