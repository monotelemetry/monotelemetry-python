import asyncio
import json
import logging
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import Mock

import httpx
import requests
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import RedirectResponse
from fastapi.responses import Response as HTTPResponse
from flask import Flask, Response
from flask import request as flask_request
from loguru import logger as loguru
from opentelemetry import context as otel_context
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import SpanLimits, TracerProvider
from opentelemetry.trace import (
    Link,
    NonRecordingSpan,
    SpanContext,
    SpanKind,
    Status,
    StatusCode,
    TraceFlags,
    TraceState,
    use_span,
)
from werkzeug.serving import make_server

import monotelemetry as mtel
from monotelemetry import opentelemetry as otel
from monotelemetry.http import ASGI, WSGI, mount_httpx, mount_requests
from monotelemetry.opentelemetry import OpenTelemetrySink, SpanEventProcessor

if find_spec("opentelemetry.logs") is not None:
    from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
    from opentelemetry.sdk.logs import LoggerProvider, LogRecordProcessor
    from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
else:
    from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
    from opentelemetry.sdk._logs import LoggerProvider, LogRecordProcessor
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor


@contextmanager
def otlp_sink(endpoint=None, headers=None):
    processor = BatchLogRecordProcessor(OTLPLogExporter(endpoint=endpoint, headers=headers))
    try:
        yield OpenTelemetrySink.from_processor(processor)
    finally:
        processor.shutdown()


@contextmanager
def serve(app):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", ws="none"))
        thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]})
        thread.start()
        try:
            deadline = time.monotonic() + 5
            while not server.started:
                assert thread.is_alive() and time.monotonic() < deadline
                time.sleep(0.01)
            yield f"http://127.0.0.1:{sock.getsockname()[1]}"
        finally:
            server.should_exit = True
            thread.join(timeout=5)


def test_notifications_to_otlp(monkeypatch, init_emitter):
    batches = []

    class Collector(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/v1/logs"
            assert self.headers["Content-Type"] == "application/x-protobuf"
            payload = self.rfile.read(int(self.headers["Content-Length"]))
            batches.append(ExportLogsServiceRequest.FromString(payload))
            self.send_response(200)
            self.end_headers()

    app = FastAPI()
    app.add_middleware(ASGI)

    @app.post("/notify/{recipient}")
    async def notify(recipient: str):
        async def send():
            await asyncio.sleep(0)
            if not mtel.context():
                mtel.event("notification.skipped")
                return
            with mtel.scope(service="inherited"):
                mtel.event(
                    "notification.sent",
                    service="target",
                    recipient_id=recipient,
                    meta={"links": [1, 2, None, "null"]},
                )

        await asyncio.create_task(send())
        return mtel.context()

    with ThreadingHTTPServer(("127.0.0.1", 0), Collector) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            monkeypatch.delenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", raising=False)
            monkeypatch.setenv(
                "OTEL_EXPORTER_OTLP_ENDPOINT", f"http://127.0.0.1:{server.server_port}"
            )
            with otlp_sink() as sink, serve(app) as base:
                emitter = init_emitter("notifications", sink=sink, service_instance_id="worker-1")
                with httpx.Client(base_url=base) as client:
                    mount_httpx(client)
                    with mtel.scope(user_id="U7", tenant_id="T9", request_id="R3"):
                        with mtel.scope(post_id="P42", comment_id="中文, = 50%"):
                            result = client.post("/notify/U2").json()
                            assert result == {
                                "user_id": "U7",
                                "comment_id": "中文, = 50%",
                                "tenant_id": "T9",
                                "request_id": "R3",
                                "post_id": "P42",
                            }
                        assert "post_id" not in mtel.context()
                    assert client.post("/notify/U5").json() == {}
                emitter.flush()
                assert batches
        finally:
            server.shutdown()
            thread.join()
    groups = [group for batch in batches for group in batch.resource_logs]
    resource = {item.key: item.value.string_value for item in groups[0].resource.attributes}
    assert resource == {"service.name": "notifications", "service.instance.id": "worker-1"}
    records = [
        record for group in groups for stream in group.scope_logs for record in stream.log_records
    ]
    assert [r.event_name for r in records] == ["notification.sent", "notification.skipped"]
    maps_by_event = []
    for record in records:
        attrs = {item.key: item.value for item in record.attributes}
        assert len(record.attributes) == len(attrs)
        assert attrs["code.file.path"].string_value == "test_http.py"
        assert attrs["code.line.number"].int_value > 0
        maps = {field: group_fields(attrs, field) for field in ("body", "context", "source")}
        source = maps["source"]
        assert set(source) == {"component"}
        assert source["component"].string_value.endswith("test_http")
        maps_by_event.append(maps)
    context = maps_by_event[0]["context"]
    assert context["service"].string_value == "inherited"
    assert context["comment_id"].string_value == "中文, = 50%"
    body = maps_by_event[0]["body"]
    assert body["service"].string_value == "target"
    assert body["recipient_id"].string_value == "U2"
    links = body["meta"].kvlist_value.values[0].value.array_value.values
    assert links[1].int_value == 2
    assert links[2].WhichOneof("value") is None
    assert links[3].string_value == "null"
    assert maps_by_event[1]["body"] == maps_by_event[1]["context"] == {}


def test_parallel_requests_and_redirects(init_emitter):
    records = []
    init_emitter("comments", sink=records.append)
    app = FastAPI()
    app.add_middleware(ASGI)
    external = FastAPI()

    @external.get("/external")
    async def external_headers(request: Request):
        return request.headers.get("baggage")

    @app.get("/local")
    async def local(request: Request):
        await asyncio.sleep(0)
        mtel.event("comment.posted", characters=128)
        return request.headers.get("baggage")

    @app.get("/redirect")
    async def redirect():
        return RedirectResponse(other + "/external")

    async def run():
        async with httpx.AsyncClient(base_url=base, follow_redirects=True) as client:
            mount_httpx(client, base)

            async def publish(user):
                with mtel.scope(user_id=user):
                    response = await client.get("/local", headers={"baggage": "tag=abc;k=v"})
                    assert response.json() == f"tag=abc;k=v,user_id={user}"
                    assert (await client.get("/redirect")).json() is None
                    assert (await client.get(other + "/external")).json() is None

            await asyncio.gather(publish("U7"), publish("U9"))
            request = client.build_request("GET", "/local")
            with mtel.scope(user_id="U3"):
                assert (await client.send(request)).json() == "user_id=U3"
            assert (await client.send(request)).json() is None

    with serve(external) as other, serve(app) as base:
        asyncio.run(run())
    assert sorted(item["context"]["user_id"] for item in records[:2]) == ["U7", "U9"]
    assert records[2]["context"] == {"user_id": "U3"}
    assert all(record["context"]["tag"] == "abc" for record in records[:2])
    assert records[3]["context"] == {}
    assert records[3]["body"] == {"characters": 128}
    assert records[3]["source"]["service"] == "comments"


def test_requests_session_mounts_on_one_origin_only():
    internal = FastAPI()
    external = FastAPI()

    @internal.get("/local")
    async def local(request: Request):
        return request.headers.get("baggage")

    @internal.get("/next")
    async def next_page():
        return RedirectResponse(other + "/elsewhere")

    @external.get("/elsewhere")
    async def elsewhere(request: Request):
        return request.headers.get("baggage")

    with serve(internal) as base, serve(external) as other, requests.Session() as client:
        mount_requests(client, base)
        with mtel.scope(product_id="P42", user_id="U7"):
            assert client.get(base + "/local", timeout=5).json() == "product_id=P42,user_id=U7"
            headers = {"Baggage": b"user_id=;origin=app"}
            response = client.get(base + "/local", headers=headers, timeout=5)
            assert response.json() == "user_id=;origin=app,product_id=P42"
            assert client.get(base + "/next", timeout=5).json() is None
        assert client.get(base + "/local", timeout=5).json() is None


def test_flask_stream_and_custom_otlp_path(init_emitter):
    app = Flask(__name__)
    app.wsgi_app = WSGI(app.wsgi_app)
    records = []

    @app.get("/comments")
    def comments():
        def stream():
            yield "first"
            mtel.event("comment.sent", characters=20)
            yield "second"

        return Response(stream())

    @app.post("/ingest/logs")
    def ingest():
        payload = ExportLogsServiceRequest.FromString(flask_request.data)
        for group in payload.resource_logs:
            for stream in group.scope_logs:
                records.extend(stream.log_records)
        result = ExportLogsServiceResponse()
        result.partial_success.rejected_log_records = 1
        return Response(result.SerializeToString(), content_type="application/x-protobuf")

    with make_server("127.0.0.1", 0, app, threaded=True) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with otlp_sink(base + "/ingest/logs") as sink, requests.Session() as client:
                init_emitter("comments", sink=sink)
                mount_requests(client, base)
                with mtel.scope(post_id="P42"):
                    response = client.get(base + "/comments", timeout=5)
                    assert response.text == "firstsecond"
        finally:
            server.shutdown()
            thread.join()

    assert [r.event_name for r in records] == ["comment.sent"]
    attrs = {item.key: item.value for item in records[0].attributes}
    context = group_fields(attrs, "context")
    assert context["post_id"].string_value == "P42"


@contextmanager
def collect_logs(resources=None):
    collector = FastAPI()
    records = []

    @collector.post("/v1/logs")
    async def ingest(request: Request):
        payload = ExportLogsServiceRequest.FromString(await request.body())
        if resources is not None:
            resources.extend(payload.resource_logs)
        for group in payload.resource_logs:
            for stream in group.scope_logs:
                records.extend(stream.log_records)
        return HTTPResponse(media_type="application/x-protobuf")

    with (
        serve(collector) as base,
        otlp_sink(base + "/v1/logs") as sink,
        mtel.Emitter("comments", sink=sink).scope(),
    ):
        yield records, sink


def test_otlp_keeps_siblings_of_invalid_attributes(capfd):
    class Broken:
        def __str__(self):
            raise RuntimeError("private value")

    details = {}
    details["recursive"] = details
    with collect_logs() as (records, _):
        mtel.event("saved", ok=True, details=details, label=Broken())
    assert len(records) == 1
    attrs = {item.key: item.value for item in records[0].attributes}
    body = group_fields(attrs, "body")
    assert body["ok"].bool_value
    assert body["details"].WhichOneof("value") is None
    assert body["label"].WhichOneof("value") is None
    message = capfd.readouterr().err
    assert "OpenTelemetrySink" in message and "private value" not in message


def test_otlp_uses_recorded_ids_before_the_active_span():
    valid = SpanContext(
        trace_id=0x0123456789ABCDEF0123456789ABCDEF,
        span_id=0x0123456789ABCDEF,
        is_remote=True,
        trace_flags=TraceFlags(3),
    )
    invalid = SpanContext(valid.trace_id, 0, False, TraceFlags(1))
    local = {"trace_id": "a" * 32, "span_id": "b" * 16, "trace_flags": "01"}
    with collect_logs() as (records, _):
        with use_span(NonRecordingSpan(valid)):
            with mtel.scope(**local):
                mtel.event("comment.posted")
            with mtel.scope(trace_id=f"{valid.trace_id:032x}"):
                mtel.event("partial")
            with mtel.scope(trace_id="0" * 32, span_id=local["span_id"]):
                mtel.event("invalid")
            with mtel.scope(trace_id=f"{valid.trace_id:032x}", span_id=f"{valid.span_id:016x}"):
                mtel.event("matching")
            mtel.event("active")
        with mtel.scope(**local):
            mtel.event("offline")
        with use_span(NonRecordingSpan(invalid)):
            mtel.event("comment.hidden")
        missing = Mock(spec=NonRecordingSpan)
        missing.get_span_context.return_value = None
        with use_span(missing):
            mtel.event("comment.deleted")
        mtel.event("comment.restored")

    explicit, partial, zero, matching, active, offline, *untraced = records
    for record in (explicit, offline):
        assert record.trace_id.hex() == local["trace_id"]
        assert record.span_id.hex() == local["span_id"]
        assert record.flags == 0
        attrs = {item.key: item.value for item in record.attributes}
        assert set(group_fields(attrs, "context")) == {"trace_flags"}
    for record in (active, matching):
        assert record.trace_id.hex() == f"{valid.trace_id:032x}"
        assert record.span_id.hex() == f"{valid.span_id:016x}"
        assert record.flags == 3
    for record in (partial, zero, *untraced):
        assert not record.trace_id and not record.span_id and not record.flags
    assert "context.trace_id" in {item.key for item in partial.attributes}


def group_fields(attrs, name):
    assert name not in attrs
    prefix = f"{name}."
    return {k.removeprefix(prefix): v for k, v in attrs.items() if k.startswith(prefix)}


def fields(value):
    return {item.key: item.value for item in value.kvlist_value.values}


def test_python_logging_and_loguru_to_otlp():
    handler = mtel.LoggingHandler()
    logger = logging.getLogger("comments.server")
    levels = {
        emitter: emitter.level
        for emitter in (logger, logging.getLogger("httpx"), logging.getLogger("httpcore"))
    }
    for emitter in levels:
        emitter.addHandler(handler)
        emitter.setLevel(logging.DEBUG)
    handle = loguru.add(handler, format="{message}", level="TRACE")
    try:
        with collect_logs() as (records, _), mtel.scope(post_id="P42"):
            start = time.time_ns()
            logger.warning("Hidden %s", "C1", extra={"event_name": "comment.hidden", "attempt": 2})
            with use_span(NonRecordingSpan(SpanContext(123, 17, False, TraceFlags(1)))):
                logger.info("Restored")
            loguru.bind(event_name="comment.created", characters=42, level="editor").success(
                "Sent {}", "C2"
            )
            loguru.bind(event_name="comment.read").trace("Read {}", "C3")
            end = time.time_ns()
    finally:
        loguru.remove(handle)
        for emitter, level in levels.items():
            emitter.removeHandler(handler)
            emitter.setLevel(level)
        handler.close()
    assert [r.event_name for r in records] == [
        "comment.hidden",
        "log",
        "comment.created",
        "comment.read",
    ]
    for record in records:
        assert start - 1_000_000 <= record.time_unix_nano <= end + 1_000_000
        attrs = {item.key: item.value for item in record.attributes}
        assert group_fields(attrs, "context")["post_id"].string_value == "P42"
        source = group_fields(attrs, "source")
        assert source == {}
        assert attrs["code.file.path"].string_value.endswith("test_http.py")
        body = group_fields(attrs, "body")
        assert not {"message", "levelname", "levelno", "event_name"} & body.keys()
        if record.event_name == "comment.hidden":
            assert record.body.string_value == "Hidden C1"
            assert record.severity_text == "WARNING"
            assert record.severity_number == 13
            assert "level" not in body
            assert body["attempt"].int_value == 2
        elif record.event_name == "log":
            assert record.body.string_value == "Restored"
            assert record.severity_text == "INFO"
            assert record.severity_number == 9
            assert record.trace_id.hex() == f"{123:032x}"
            assert record.span_id.hex() == f"{17:016x}"
            assert set(group_fields(attrs, "context")) == {"post_id"}
        elif record.event_name == "comment.read":
            assert record.body.string_value == "Read C3"
            assert record.severity_text == "TRACE"
            assert record.severity_number == 1
        else:
            assert record.body.string_value == "Sent C2"
            assert record.severity_text == "SUCCESS"
            assert record.severity_number == 12
            assert body["level"].string_value == "editor"
            assert body["characters"].int_value == 42


@contextmanager
def capture_logger(name, handler):
    logger = logging.getLogger(name)
    previous = logger.level
    logger.setLevel(1)
    logger.addHandler(handler)
    try:
        yield logger
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous)
        handler.close()


def test_logging_and_loguru_share_fields_and_preserve_application_values(init_emitter):
    captured = []
    init_emitter("comments", sink=captured.append)
    handler = mtel.LoggingHandler()
    handle = loguru.add(handler, format=lambda _: "{message}")
    metadata = {"event_name": "comment.failed", "exc_type": "custom", "attempt": 2}
    try:
        with capture_logger("comments.errors", handler) as logger:
            try:
                raise ValueError("invalid comment")
            except ValueError:
                logger.exception("Could not save", extra=metadata)
                loguru.bind(message="payload", levelname="client", levelno=7, **metadata).exception(
                    "Could not save"
                )
    finally:
        loguru.remove(handle)
    assert len(captured) == 2
    with collect_logs() as (records, sink):
        for event in json.loads(json.dumps(captured)):
            assert event["name"] == "comment.failed"
            body = event["body"]
            assert "event_name" not in body
            assert body["exc_type"] == "custom"
            assert "instrumentation" not in event["source"]
            assert not any(key.startswith("log.") for key in body)
            assert body["exc_message"] == "invalid comment"
            assert "ValueError: invalid comment" in body["exc_text"]
            sink(event)
    assert captured[0]["body"]["message"] == "Could not save"
    assert captured[1]["body"]["message"] == "payload"
    assert captured[1]["body"]["levelname"] == "client"
    assert captured[1]["body"]["levelno"] == 7
    assert len(records) == 2
    assert {record.body.string_value for record in records} == {"Could not save", "payload"}
    for record in records:
        assert record.event_name == "comment.failed"
        attrs = {item.key: item.value for item in record.attributes}
        assert attrs["exception.type"].string_value == "custom"
        assert attrs["exception.message"].string_value == "invalid comment"
        assert "ValueError: invalid comment" in attrs["exception.stacktrace"].string_value
        body = group_fields(attrs, "body")
        assert "exc_type" not in body and "message" not in body
        assert body["attempt"].int_value == 2
        if record.body.string_value == "payload":
            assert not record.severity_text and not record.severity_number
            assert body["levelname"].string_value == "client"
            assert body["levelno"].int_value == 7
        else:
            assert record.severity_text == "ERROR" and record.severity_number == 17


def test_explicit_empty_values_block_logging_defaults(init_emitter):
    captured = []
    init_emitter("comments", sink=captured.append)
    with capture_logger("comments.errors", mtel.LoggingHandler()) as logger:
        for value in (None, False, 0, ""):
            fields = dict.fromkeys(("message", "levelname", "levelno"), value)
            logger.warning("retry", extra={"extra": fields})
            assert captured[-1]["body"] == fields
            assert all(item is value for item in captured[-1]["body"].values())
    assert len(captured) == 4


def test_buffered_logging_preserves_native_levels_and_user_fields(init_emitter):
    events = []
    init_emitter("comments", sink=events.append)
    handler = mtel.LoggingHandler(level=5)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    levels = {
        6: 0,
        10: 5,
        12: 7,
        19: 8,
        20: 9,
        23: 12,
        30: 13,
        35: 16,
        40: 17,
        41: 18,
        50: 21,
        53: 24,
        60: 24,
    }
    with capture_logger("comments.review", handler) as logger:
        logger.log(4, "below handler threshold")
        for level in levels:
            logger.log(
                level,
                "Accepted %d",
                level,
                extra={"event_name": "comment.accepted", "level": "editor"},
            )
    assert len(events) == len(levels)
    with collect_logs() as (records, sink):
        for event in json.loads(json.dumps(events)):
            sink(event)
        filtered = deepcopy(events[0])
        filtered["body"].clear()
        sink(filtered)
    empty = records.pop()
    assert not empty.severity_number and not empty.severity_text
    assert empty.body.string_value == "comment.accepted"
    assert len(records) == len(events)
    for level, event, record in zip(levels, json.loads(json.dumps(events)), records, strict=True):
        assert list(event) == ["time", "name", "body", "source", "context"]
        assert event["name"] == record.event_name == "comment.accepted"
        assert event["body"] == {
            "message": f"Accepted {level}",
            "level": "editor",
            "levelname": logging.getLevelName(level),
            "levelno": level,
        }
        assert record.body.string_value == event["body"]["message"]
        assert record.severity_number == levels[level]
        attrs = {item.key: item.value for item in record.attributes}
        body = group_fields(attrs, "body")
        assert body["level"].string_value == "editor"
        if record.severity_number:
            assert record.severity_text == event["body"]["levelname"]
            assert set(body) == {"level"}
        else:
            assert not record.severity_text
            assert set(body) == {"level", "levelno", "levelname"}
            assert body["levelname"].string_value == event["body"]["levelname"]
            assert body["levelno"].int_value == level


def test_logging_and_direct_events_share_the_same_projection():
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    tracer = provider.get_tracer("comments.backend")
    handler = mtel.LoggingHandler()
    payload = {
        "message": "Saved",
        "levelname": "WARNING",
        "levelno": logging.WARNING,
        "level": "editor",
    }
    local = {"trace_id": "domain-trace", "span_id": "domain-span"}
    try:
        with (
            collect_logs() as (records, _),
            mtel.scope(**local),
            capture_logger("comments.backend", handler) as logger,
        ):
            with tracer.start_as_current_span("log", attributes=payload) as span:
                mtel.event("comment.saved", **payload)
                logger.warning("Saved", extra={"level": "editor"})
                span.add_event("log", payload)
            assert mtel.context() == local
    finally:
        provider.shutdown()
    records.sort(key=lambda r: r.time_unix_nano)
    assert [record.event_name for record in records] == [
        "comment.saved",
        "log",
        "log",
        "span",
    ]
    for record in records:
        assert not record.trace_id and not record.span_id
        attrs = {item.key: item.value for item in record.attributes}
        assert {k: v.string_value for k, v in group_fields(attrs, "context").items()} == local
        body = group_fields(attrs, "body")
        if record.event_name == "span":
            assert not record.severity_number and not record.severity_text
            assert record.body.string_value == "span"
            assert attrs["levelno"].int_value == logging.WARNING
            assert attrs["levelname"].string_value == "WARNING"
            assert attrs["message"].string_value == "Saved"
            continue
        assert record.severity_number == 13
        assert record.severity_text == "WARNING"
        assert record.body.string_value == "Saved"
        assert body["level"].string_value == "editor"
        assert "message" not in attrs and "levelname" not in attrs and "levelno" not in attrs


def test_span_locations_and_attached_event_fields_export_independently():
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    tracer = provider.get_tracer("files")
    old = {"code.filepath": "worker.py", "code.lineno": 7}
    with collect_logs() as (records, _):
        with tracer.start_as_current_span("read", attributes=old) as span:
            span.add_event("file.read", old)
            span.add_event("file.sent", {**old, "code.file.path": "send.py", "code.line.number": 8})
        provider.shutdown()
    assert [r.event_name for r in records] == [
        "span",
        "file.read",
        "file.sent",
    ]
    for record in records:
        attrs = {item.key: item.value for item in record.attributes}
        assert "code_location" not in group_fields(attrs, "source")
        if record.event_name == "file.sent":
            assert attrs["code.file.path"].string_value == "send.py"
            assert attrs["code.line.number"].int_value == 8
            assert attrs["body.code.filepath"].string_value == "worker.py"
            assert attrs["body.code.lineno"].int_value == 7
        else:
            assert attrs["code.file.path"].string_value == "worker.py"
            assert attrs["code.line.number"].int_value == 7
            assert not {"code.filepath", "code.lineno"} & attrs.keys()


def test_span_context_sink_fills_only_compatible_ids(init_emitter):
    events = []
    init_emitter("jobs", sink=otel.SpanContextSink(events.append))
    span = SpanContext(123, 17, False, TraceFlags(1))
    pair = {"trace_id": f"{span.trace_id:032x}", "span_id": f"{span.span_id:016x}"}
    with use_span(NonRecordingSpan(span)):
        for fields in ({}, {"trace_id": pair["trace_id"]}, {"span_id": pair["span_id"]}, pair):
            with mtel.scope(**fields):
                mtel.event("job.started")
                assert events.pop()["context"] == pair
                assert mtel.context() == fields
        for fields in ({"trace_id": "other"}, {"span_id": ""}, {"trace_id": "A", "span_id": "B"}):
            with mtel.scope(**fields):
                mtel.event("job.started")
                assert events.pop()["context"] == fields


def test_captured_spans_and_logs_keep_conflicting_ids(init_emitter):
    events = []
    init_emitter("jobs", sink=events.append)
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    tracer = provider.get_tracer("jobs")
    with capture_logger("jobs", mtel.LoggingHandler()) as logger:
        for fields in ({"trace_id": "other"}, {"span_id": ""}):
            events.clear()
            with mtel.scope(**fields), tracer.start_as_current_span("job") as span:
                logger.info("working")
                span.add_event("step")
            assert [event["context"] for event in events] == [fields] * 3
    provider.shutdown()


def test_otel_recording_spans_and_explicit_events_to_otlp():
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    tracer = provider.get_tracer("comments.backend")
    start = 1_700_000_000_123_456_789
    with collect_logs() as (records, _):
        with mtel.scope(post_id="P42"):
            parent = tracer.start_span("ingress", kind=SpanKind.SERVER, start_time=start)
            with use_span(parent):
                child = tracer.start_span(
                    "prepare",
                    kind=SpanKind.CLIENT,
                    start_time=start + 5,
                    links=[Link(parent.get_span_context(), {"rel": "request"})],
                )
                child.update_name("write")
                child.set_attribute("rows", 3)
                child.set_attribute("body.duration_s", 42)
                child.add_event(
                    "comment.persisted",
                    {"code.file.path": "comments.py", "code.line.number": 7, "id": 1},
                    timestamp=start + 7,
                )
                child.set_status(Status(StatusCode.ERROR, "busy"))
            child.end(end_time=start + 9)
        parent.end(end_time=start + 10)
        provider.shutdown()
    records.sort(key=lambda r: r.time_unix_nano)
    assert [r.event_name for r in records] == ["comment.persisted", "span", "span"]
    assert [r.time_unix_nano - start for r in records] == [7, 9, 10]
    for index, record in enumerate(records):
        identity = (parent if index == 2 else child).get_span_context()
        attrs = {item.key: item.value for item in record.attributes}
        context = group_fields(attrs, "context")
        if index == 2:
            assert context == {}
        else:
            assert set(context) == {"post_id"}
            assert context["post_id"].string_value == "P42"
        assert record.trace_id.hex() == f"{identity.trace_id:032x}"
        assert record.span_id.hex() == f"{identity.span_id:016x}"
        source = group_fields(attrs, "source")
        body = group_fields(attrs, "body")
        if index == 0:
            assert "trace_flags" not in source
            assert source["component"].string_value == "comments.backend"
            assert body["id"].int_value == 1
            assert "id" not in attrs
            assert record.flags == 0
            assert attrs["code.file.path"].string_value == "comments.py"
            assert attrs["code.line.number"].int_value == 7
            continue
        assert source == {}
        assert record.flags == identity.trace_flags
        if index == 2:
            assert body["duration_s"].double_value == 1e-8
            assert body["kind"].string_value == "server"
            assert body["span_name"].string_value == "ingress"
            assert "parent_span_id" not in body
            assert body["status"].string_value == "unset"
            continue
        assert body["duration_s"].double_value == 4e-9
        assert body["kind"].string_value == "client"
        assert body["span_name"].string_value == "write"
        assert body["parent_span_id"].string_value == records[2].span_id.hex()
        assert body["status"].string_value == "error"
        assert body["status_message"].string_value == "busy"
        assert fields(body["attributes"])["body.duration_s"].int_value == 42
        assert attrs["rows"].int_value == 3
        link = fields(body["links"].array_value.values[0])
        assert link["trace_id"].string_value == records[2].trace_id.hex()
        assert link["span_id"].string_value == records[2].span_id.hex()
        assert fields(link["attributes"])["rel"].string_value == "request"


def test_buffered_events_keep_observation_time_and_ignore_the_replay_span(init_emitter):
    captured = []
    original = SpanContext(123, 17, True, TraceFlags(3))
    unrelated = SpanContext(321, 71, False, TraceFlags(1))
    local = {"trace_id": "domain-trace", "span_id": "domain-span"}
    payload = {
        "error.type": "rejected",
        "exception.type": "ValueError",
        "trace_id": "own",
        "span_id": "own",
    }
    init_emitter("comments", sink=otel.SpanContextSink(captured.append))
    before = time.time_ns()
    with mtel.scope(**local), capture_logger("comments.delay", mtel.LoggingHandler()) as logger:
        with use_span(NonRecordingSpan(original)):
            mtel.event("exception", **payload)
            logger.exception("recorded outside an exception")
        mtel.event("log", **payload)
    after = time.time_ns()
    with collect_logs() as (records, sink):

        def export():
            with use_span(NonRecordingSpan(unrelated)):
                for event in json.loads(json.dumps(captured)):
                    sink(event)

        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(export).result()
    records.sort(key=lambda r: r.time_unix_nano)
    assert [r.event_name for r in records] == ["exception", "log", "log"]
    for index, record in enumerate(records):
        assert before <= record.observed_time_unix_nano <= after
        attrs = {item.key: item.value for item in record.attributes}
        assert (
            not {
                "error.type",
                "exception.type",
                "exception.message",
                "exception.stacktrace",
                "trace_id",
                "span_id",
            }
            & attrs.keys()
        )
        assert {k: v.string_value for k, v in group_fields(attrs, "context").items()} == local
        if index != 1:
            assert {k: v.string_value for k, v in group_fields(attrs, "body").items()} == payload
        assert not record.trace_id and not record.span_id and not record.flags


def test_direct_exceptions_map_to_otlp_without_changing_the_original_event():
    captured = []
    with mtel.Emitter(sink=captured.append).scope():
        try:
            raise ValueError("invalid comment")
        except ValueError as exc:
            mtel.event("comment.failed", error=exc, cause=exc)
    original = captured[0]
    replay = json.loads(json.dumps(original))
    replay["body"]["error"]["attempt"] = 2
    with collect_logs() as (records, sink):
        sink(original)
        sink(replay)
        mtel.event("comment.rejected", error={"exc_type": "custom", "exc_text": "note"})
        mtel.event("comment.skipped", exc_text="primary", error=ValueError("secondary"))
    assert original["body"]["error"] == original["body"]["cause"]
    assert replay["body"]["error"] == {**original["body"]["error"], "attempt": 2}
    direct, edited, partial, conflict = [{a.key: a.value for a in r.attributes} for r in records]
    for attrs in (direct, edited):
        assert attrs["exception.type"].string_value == "ValueError"
        assert attrs["exception.message"].string_value == "invalid comment"
        assert attrs["exception.stacktrace"].string_value == original["body"]["error"]["exc_text"]
        assert fields(attrs["body.cause"])["exc_type"].string_value == "ValueError"
    assert "body.error" not in direct
    assert fields(edited["body.error"])["attempt"].int_value == 2
    assert not any(key.startswith("exception.") for key in partial)
    assert fields(partial["body.error"])["exc_text"].string_value == "note"
    assert conflict["exception.stacktrace"].string_value == "primary"
    assert "exception.message" not in conflict
    assert fields(conflict["body.error"])["exc_message"].string_value == "secondary"


def test_python_exceptions_keep_tracebacks_and_instrumentation_scopes():
    resources = []
    handler = mtel.LoggingHandler()
    handle = loguru.add(handler, format=lambda _: "{message}")
    try:
        with (
            collect_logs(resources),
            capture_logger("comments.errors", handler) as logger,
        ):
            try:
                raise ValueError("invalid comment\nC9")
            except ValueError:
                logger.exception("Could not save %s", "C9", stack_info=True)
                loguru.opt(exception=True).error("Could not save {}", "C9")
            logger.error(
                "No exception",
                extra={"exc_type": "custom", "exc_message": "note", "exception": "text"},
            )
            logger.error("Declined", extra={"error.type": "rejected", "private": "value"})
    finally:
        loguru.remove(handle)
    entries = [
        (record, stream.scope.name)
        for group in resources
        for stream in group.scope_logs
        for record in stream.log_records
    ]
    entries.sort(key=lambda pair: pair[0].time_unix_nano)
    assert [scope for _, scope in entries] == [
        "comments.errors",
        __name__,
        "comments.errors",
        "comments.errors",
    ]
    for i, (record, _) in enumerate(entries):
        attrs = {item.key: item.value for item in record.attributes}
        assert (
            attrs["code.function.name"].string_value
            == test_python_exceptions_keep_tracebacks_and_instrumentation_scopes.__name__
        )
        assert attrs["code.file.path"].string_value == Path(__file__).name
        assert attrs["code.line.number"].int_value > 0
        body = group_fields(attrs, "body")
        if i < 2:
            assert record.body.string_value == "Could not save C9"
            assert attrs["exception.type"].string_value == "ValueError"
            assert attrs["exception.message"].string_value == "invalid comment\nC9"
            assert "ValueError: invalid comment\nC9" in attrs["exception.stacktrace"].string_value
            assert not {"exc_type", "exc_message", "exc_text"} & body.keys()
        else:
            assert not any(key.startswith("exception.") for key in attrs)
        if i == 0:
            assert "Stack" in attrs["code.stacktrace"].string_value
            assert "stack_info" not in body
        if i == 2:
            assert body["exc_type"].string_value == "custom"
        assert "error.type" not in attrs
        if i == 3:
            assert body["error.type"].string_value == "rejected"
            assert "private" not in attrs


def test_resource_aliases_and_colon_separated_locations(init_emitter):
    captured = []
    custom = {
        "deployment_environment": "development",
        "location": "rack:12",
        "version": "protocol-v1",
        "instance_id": "i1",
        "region": "north",
        "zone": "private",
        "cluster": "orders",
        "namespace": "billing",
        "pod": "group-a",
        "container": "invoices",
    }
    init_emitter(
        "comments",
        sink=captured.append,
        service_version="2",
        service_instance_id="i1",
        environment="prod",
        cloud_region="eu",
        cloud_availability_zone="w1",
        host="node",
        process_id="173",
        k8s_cluster="cluster",
        k8s_namespace="ns",
        k8s_pod="p1",
        k8s_container="web",
        additional="source-only",
        **custom,
    )
    for path in [
        r"C:\projects\comments.py:42",
        "invalid",
        ":10",
        "script.py:0",
        "script.py:7:9",
        "script.py::7",
        "file:-1",
        "path:99x",
        "file:18446744073709551616",
    ]:
        mtel.event("comment.saved")
        captured[-1]["source"]["code_location"] = path
    second = mtel.Emitter(
        "comments",
        sink=captured.append,
        environment="staging",
        process_id="unknown",
        **custom,
        **{"deployment.environment.name": "prod"},
    )
    second.event("comment.saved")
    captured[-1]["source"]["code_location"] = "unavailable"
    resources = []
    with collect_logs(resources) as (records, sink):
        for event in captured:
            sink(event)
    assert len(records) == len(captured)
    attrs = {item.key: item.value for item in resources[0].resource.attributes}
    assert attrs.pop("process.pid").int_value == 173
    assert {k: v.string_value for k, v in attrs.items()} == {
        "service.name": "comments",
        "service.version": "2",
        "service.instance.id": "i1",
        "deployment.environment.name": "prod",
        "cloud.region": "eu",
        "cloud.availability_zone": "w1",
        "host.name": "node",
        "k8s.cluster.name": "cluster",
        "k8s.namespace.name": "ns",
        "k8s.pod.name": "p1",
        "k8s.container.name": "web",
    }
    explicit = {item.key: item.value for item in resources[-1].resource.attributes}
    assert "process.pid" not in explicit
    assert not any(key.startswith("k8s.") for key in explicit)
    assert explicit["deployment.environment.name"].string_value == "prod"
    for index, (event, record) in enumerate(zip(captured, records, strict=True)):
        attrs = {item.key: item.value for item in record.attributes}
        expected = {"component": event["source"]["component"], **custom}
        if index:
            expected["code_location"] = event["source"]["code_location"]
        if index == len(records) - 1:
            expected.update(environment="staging", process_id="unknown")
        else:
            expected["additional"] = "source-only"
        assert {k: v.string_value for k, v in group_fields(attrs, "source").items()} == expected
        if index == 0:
            assert attrs["code.file.path"].string_value == r"C:\projects\comments.py"
            assert attrs["code.line.number"].int_value == 42
        else:
            assert not {"code.file.path", "code.line.number"} & attrs.keys()


def test_typed_source_and_log_fields_survive_export_to_multiple_sinks(init_emitter):
    captured = []
    node = {"id": 17, "roles": ["api", "worker"], "active": True}
    init_emitter(
        "comments",
        sink=captured.append,
        process_id=173,
        cloud_region=node,
        env="sandbox",
        service_version=False,
        code_location={"line": 12},
        component="app",
    )
    with mtel.scope(post_id="42"), capture_logger("comments", mtel.LoggingHandler()) as logger:
        logger.warning("Saved", extra={"n": 1})
    assert captured[0]["source"]["component"] == "app"
    assert captured[0]["source"]["code_location"] == {"line": 12}
    original = deepcopy(captured[0])
    resources = []
    with collect_logs(resources) as (records, sink):
        sink(captured[0])
    assert captured[0] == original
    assert original["source"]["cloud_region"] == node
    assert original["context"] == {"post_id": "42"}
    resource = {item.key: item.value for item in resources[0].resource.attributes}
    assert set(resource) == {"service.name", "process.pid"}
    assert resource["process.pid"].int_value == 173
    attrs = {item.key: item.value for item in records[0].attributes}
    assert set(group_fields(attrs, "body")) == {"n"}
    source = group_fields(attrs, "source")
    assert set(source) == {"cloud_region", "env", "service_version", "code_location"}
    assert source["env"].string_value == "sandbox"
    assert source["service_version"].WhichOneof("value") == "bool_value"
    assert fields(source["code_location"])["line"].int_value == 12
    region = fields(source["cloud_region"])
    assert region["id"].int_value == 17
    assert region["active"].bool_value
    assert [v.string_value for v in region["roles"].array_value.values] == ["api", "worker"]


def test_native_spans_keep_scope_resource_and_original_attributes_after_buffering(init_emitter):
    resource = Resource(
        {"service.name": "existing", "process.pid": 42, "tags": ["a", "b"]},
        schema_url="https://schemas.test/resource",
    )
    provider = TracerProvider(resource=resource, span_limits=SpanLimits(max_events=1, max_links=1))
    provider.add_span_processor(SpanEventProcessor())
    tracer = provider.get_tracer(
        "comments.storage",
        "2.0",
        schema_url="https://schemas.test/trace",
        attributes={"instrumented": True},
    )
    parent = SpanContext(321, 71, True, TraceFlags(3), TraceState([("vendor", "ok")]))
    linked = SpanContext(12, 33, True, TraceFlags(3), TraceState([("upstream", "one")]))
    captured = []
    init_emitter("comments", sink=captured.append, host="node", process_id="99")
    with (
        use_span(NonRecordingSpan(parent)),
        tracer.start_as_current_span(
            "write",
            links=[Link(linked), Link(linked)],
            attributes={
                "db.system.name": "postgresql",
                "http.response.status_code": 500,
                "body": "original",
                "source.service": "span-service",
            },
        ) as span,
    ):
        span.add_event("evicted")
        span.record_exception(
            ValueError("invalid"), attributes={"context": "original", "cache.hit": False}
        )
        span.set_attribute("error.type", "failed_write")
        span.set_status(Status(StatusCode.ERROR))
    provider.shutdown()
    resources = []
    with collect_logs(resources) as (records, sink), ThreadPoolExecutor(max_workers=1) as pool:
        list(pool.map(sink, json.loads(json.dumps(captured))))
    assert [record.event_name for record in records] == ["span", "exception"]
    for group in resources:
        attrs = {item.key: item.value for item in group.resource.attributes}
        if not group.schema_url:
            assert group.scope_logs[0].scope.name == "monotelemetry"
            assert attrs["service.name"].string_value == "comments"
            continue
        assert group.schema_url == "https://schemas.test/resource"
        assert attrs["service.name"].string_value == "existing"
        assert attrs["process.pid"].int_value == 42
        assert attrs["host.name"].string_value == "node"
        assert [v.string_value for v in attrs["tags"].array_value.values] == ["a", "b"]
        for stream in group.scope_logs:
            assert stream.scope.name == "comments.storage"
            assert stream.scope.version == "2.0"
            assert stream.schema_url == "https://schemas.test/trace"
            assert stream.scope.attributes[0].value.bool_value
    for record in records:
        attrs = {item.key: item.value for item in record.attributes}
        assert len(attrs) == len(record.attributes)
        source = group_fields(attrs, "source")
        assert record.trace_id.hex() == f"{parent.trace_id:032x}"
        assert record.span_id.hex() == f"{span.get_span_context().span_id:016x}"
        body = group_fields(attrs, "body")
        if record.event_name == "exception":
            assert record.flags == 0
            assert "trace_flags" not in source
            assert source["scope_version"].string_value == "2.0"
            assert fields(source["resource"])["service.name"].string_value == "existing"
            for key in ("exception.type", "exception.message", "exception.stacktrace", "cache.hit"):
                assert key in body and key not in attrs
            assert body["context"].string_value == "original"
            assert group_fields(attrs, "context") == {}
            continue
        assert {k: v.string_value for k, v in source.items()} == {
            "service": "comments",
            "process_id": "99",
        }
        assert record.flags == span.get_span_context().trace_flags
        assert attrs["db.system.name"].string_value == "postgresql"
        assert attrs["http.response.status_code"].int_value == 500
        assert set(fields(body["attributes"])) == {"body", "source.service"}
        assert fields(body["attributes"])["source.service"].string_value == "span-service"
        assert fields(body["attributes"])["body"].string_value == "original"
        assert body["trace_state"].string_value == "vendor=ok"
        assert attrs["error.type"].string_value == "failed_write"
        assert body["dropped_links_count"].int_value == body["dropped_events_count"].int_value == 1
        link = fields(body["links"].array_value.values[0])
        assert link["trace_flags"].int_value == 3
        assert link["trace_state"].string_value == "upstream=one"


def test_otlp_environment_paths_and_headers(monkeypatch):
    app = FastAPI()
    received = []

    @app.post("/{path:path}")
    async def ingest(request: Request, path: str):
        received.append((request.url.path, request.headers.get("x-workspace")))
        return HTTPResponse(media_type="application/x-protobuf")

    with serve(app) as base:
        monkeypatch.delenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", raising=False)
        monkeypatch.delenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS", raising=False)
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", base + "/otlp/")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-workspace=project%20alpha")
        with otlp_sink() as sink:
            mtel.Emitter("comments", sink=sink).event("comment.posted")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", base)
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS", "x-workspace=project%2Bbeta")
        with otlp_sink() as sink:
            mtel.Emitter("comments", sink=sink).event("comment.replied")
        with otlp_sink(base + "/ingest", headers={"x-workspace": "custom"}) as sink:
            mtel.Emitter("comments", sink=sink).event("comment.hidden")
        monkeypatch.delenv("OTEL_EXPORTER_OTLP_LOGS_HEADERS")
        monkeypatch.delenv("OTEL_EXPORTER_OTLP_HEADERS")
        with otlp_sink(base + "/v1/logs") as sink:
            mtel.Emitter("comments", sink=sink).event("comment.deleted")
    assert received == [
        ("/otlp/v1/logs", "project alpha"),
        ("/", "project+beta"),
        ("/ingest", "custom"),
        ("/v1/logs", None),
    ]


def test_replayed_events_with_rfc3339_offsets():
    with collect_logs() as (records, sink):
        for timestamp in (
            "2026-01-01T08:00:00.123456789+08:00",
            "2025-12-31T19:00:00.1234567892-05:00",
            "2026-01-01T00:00:00.123456789z",
            "2026-01-01T00:00:00Z",
        ):
            sink(
                {
                    "time": timestamp,
                    "name": "comment.imported",
                    "source": {"service": "comments"},
                    "context": {},
                    "body": {"counts": {1: 5}},
                }
            )
    assert [r.time_unix_nano for r in records] == [1767225600123456789] * 3 + [1767225600000000000]
    for record in records:
        attrs = {item.key: item.value for item in record.attributes}
        assert fields(group_fields(attrs, "body")["counts"])["1"].int_value == 5


def test_redirects_strip_all_propagation_headers_until_the_chain_ends():
    first, second = FastAPI(), FastAPI()
    observed = []
    parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    headers = {"traceparent": parent, "tracestate": "vendor=one", "baggage": "post_id=P42"}

    def record(request):
        observed.append(
            {name: request.headers[name] for name in headers if name in request.headers}
        )

    @first.get("/start")
    async def start():
        return RedirectResponse("/local")

    @first.get("/local")
    async def local(request: Request):
        record(request)
        return RedirectResponse(other + "/remote")

    @second.get("/remote")
    async def remote(request: Request):
        record(request)
        return RedirectResponse(base + "/back")

    @first.get("/back")
    async def back(request: Request):
        record(request)
        return "ok"

    with (
        serve(first) as base,
        serve(second) as other,
        requests.Session() as session,
        httpx.Client(follow_redirects=True) as client,
    ):
        mount_requests(session, base)
        mount_httpx(client)
        with mtel.receive(headers.items()):
            for send in (client.get, session.get):
                assert send(base + "/start", timeout=5).json() == "ok"
                assert observed == [headers, {}, {}]
                observed.clear()
                assert send(base + "/start", headers=headers, timeout=5).json() == "ok"
                assert observed == [headers, {}, {}]
                observed.clear()


def test_borrowed_logger_provider_stays_open_and_exporter_logs_are_suppressed(init_emitter):
    records = []
    deliveries = []
    logger = logging.getLogger("mtel.test.export")
    handler = mtel.LoggingHandler()
    logger.addHandler(handler)

    class Processor(LogRecordProcessor):
        def on_emit(self, log_record):
            assert log_record.resource is not None
            assert log_record.resource.attributes == {
                "service.name": "api",
                "deployment.environment.name": "staging",
            }
            record = log_record.log_record
            assert record.attributes is not None
            assert record.attributes["source.service"] == "comments"
            assert record.attributes["source.environment"] == "staging"
            deliveries.append(record.event_name)
            logger.warning("exporting")

        def shutdown(self, timeout_millis=30000.0, **_kwargs):
            deliveries.append("closed")

        def force_flush(self, timeout_millis=30000):
            deliveries.append("flushed")
            return True

    provider = LoggerProvider(
        resource=Resource({"service.name": "api", "deployment.environment.name": "staging"}),
        shutdown_on_exit=False,
    )
    provider.add_log_record_processor(Processor())
    try:
        app = init_emitter(
            "comments",
            environment="staging",
            sink=mtel.MultiSink(records.append, OpenTelemetrySink(provider)),
        )
        mtel.event("comment.posted")
        app.flush()
        assert deliveries == ["comment.posted"]
        assert [event["name"] for event in records] == ["comment.posted"]
        assert provider.force_flush()
    finally:
        provider.shutdown()
        logger.removeHandler(handler)
    assert deliveries == ["comment.posted", "flushed", "closed"]


def test_requests_matches_explicit_and_implicit_default_ports():
    def respond(request, **kwargs):
        response = requests.Response()
        response.url = request.url
        response.request = request
        response.status_code = 200
        return response

    for scheme, port in (("https", 443), ("http", 80)):
        base = f"{scheme}://files.test"
        explicit = f"{base}:{port}"
        for origin in (base, explicit):
            with requests.Session() as session, mtel.scope(file_id="F42"):
                session.mount(f"{scheme}://", Mock(send=respond))
                mount_requests(session, origin)
                assert session.get(base).request.headers["baggage"] == "file_id=F42"
                assert session.get(explicit).request.headers["baggage"] == "file_id=F42"
                assert "baggage" not in session.get(base + ":8042").request.headers


def test_logging_format_errors_report_once_without_record_details(monkeypatch, capfd, init_emitter):
    class Broken:
        def __str__(self):
            raise AttributeError("missing field")

    records = []
    init_emitter("uploads", sink=records.append)
    monkeypatch.setattr(logging, "raiseExceptions", False)
    handler = mtel.LoggingHandler()
    with capture_logger("uploads", handler) as logger, mtel.scope(file_id="F42"):
        monkeypatch.setattr(logger, "propagate", False)
        logger.error("private record %s", Broken())
        logger.error("private record %s", Broken())
        logger.info("stored")
    message = capfd.readouterr().err
    assert message.count("LoggingHandler could not capture") == 1
    assert "private record" not in message and "missing field" not in message
    assert [record["body"]["message"] for record in records] == ["stored"]
    assert records[0]["context"] == {"file_id": "F42"}


def test_span_context_sink_captures_ids_before_queueing():
    captured = []
    original = NonRecordingSpan(SpanContext(123, 17, False, TraceFlags(1)))
    with mtel.Emitter(sink=otel.SpanContextSink(captured.append)) as app, use_span(original):
        app.event("comment.posted")

    unrelated = NonRecordingSpan(SpanContext(321, 71, False, TraceFlags(1)))
    with collect_logs() as (records, sink), use_span(unrelated):
        sink(captured[0])
    assert len(records) == 1
    assert int.from_bytes(records[0].trace_id) == 123
    assert int.from_bytes(records[0].span_id) == 17


def test_export_uses_captured_span_ids_and_preserves_edited_fields():
    events = []
    provider = TracerProvider()
    provider.add_span_processor(SpanEventProcessor())
    tracer = provider.get_tracer("store", "1.0")
    with (
        mtel.Emitter(sink=events.append) as app,
        app.scope(),
        tracer.start_as_current_span("save") as span,
    ):
        span.add_event("read", {"rows": 4})
    assert "trace_flags" not in events[1]["source"]
    other = SpanContext(span.get_span_context().trace_id, 17, False, TraceFlags(1))
    with collect_logs() as (records, output), use_span(NonRecordingSpan(other)):
        sink = otel.SpanContextSink(output)
        for event in json.loads(json.dumps(events)):
            event["source"]["trace_flags"] = 0
            sink(event)
            if event["name"] == "span":
                del event["context"]["span_id"]
                sink(event)
    provider.shutdown()
    assert len(records) == 3
    for record in records:
        attrs = {item.key: item.value for item in record.attributes}
        assert attrs["source.trace_flags"].int_value == 0
        if record.event_name == "read":
            assert attrs["body.rows"].int_value == 4
            assert "rows" not in attrs
        if "context.trace_id" in attrs:
            assert not record.trace_id and not record.span_id
        else:
            assert record.span_id.hex() == f"{span.get_span_context().span_id:016x}"
            assert record.flags == (
                span.get_span_context().trace_flags if record.event_name == "span" else 0
            )
    assert sum(bool(record.span_id) for record in records) == 2


def test_suppressed_instrumentation_keeps_logging_for_other_sinks():
    local = []
    with (
        collect_logs() as (records, sink),
        mtel.Emitter(sink=mtel.MultiSink(local.append, sink)).scope(),
        capture_logger("uploader", mtel.LoggingHandler()) as logger,
    ):
        token = otel_context.attach(
            otel_context.set_value(otel_context._SUPPRESS_INSTRUMENTATION_KEY, True)
        )
        try:
            logger.info("sending")
        finally:
            otel_context.detach(token)
        logger.info("sent")
    assert [event["body"]["message"] for event in local] == ["sending", "sent"]
    assert [record.body.string_value for record in records] == ["sent"]


def test_interleaved_wsgi_streams_keep_request_state_until_close():
    closed = []

    def app(environ, start_response):
        with mtel.scope(chunk="1"):
            try:
                yield mtel.context()["request"].encode()
                yield mtel.inject_headers()["baggage"].encode()
            finally:
                closed.append(mtel.context())

    serve = WSGI(app)
    first = serve({"HTTP_BAGGAGE": "request=A"}, None)
    second = serve({"HTTP_BAGGAGE": "request=B"}, None)
    assert next(first) == b"A"
    assert mtel.context() == {}
    assert next(second) == b"B"
    assert next(first) == b"chunk=1,request=A"
    first.close()
    assert next(second) == b"chunk=1,request=B"
    second.close()
    assert mtel.inject_headers() == {}
    assert closed == [{"request": "A", "chunk": "1"}, {"request": "B", "chunk": "1"}]
