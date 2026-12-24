import asyncio
import socket
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import requests
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import RedirectResponse
from fastapi.responses import Response as HTTPResponse
from flask import Flask, Response
from flask import request as flask_request
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
    ExportLogsServiceResponse,
)
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags, use_span
from werkzeug.serving import make_server

import monotelemetry as mtel
from monotelemetry.http import ASGI, WSGI, httpx_hooks, mount_requests
from monotelemetry.otlp import OTLP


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


def test_notifications_to_otlp(monkeypatch):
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
    app.add_middleware(ASGI, propagation=mtel.Propagation("user_id", "comment_id", "post_id"))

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

    outgoing = mtel.Propagation("user_id", "comment_id", "post_id", "unaccepted")
    with ThreadingHTTPServer(("127.0.0.1", 0), Collector) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            monkeypatch.delenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", raising=False)
            monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", f"127.0.0.1:{server.server_port}")
            with OTLP() as sink, serve(app) as base:
                mtel.init("notifications", sink=sink, instance_id="worker-1")
                with httpx.Client(base_url=base, event_hooks=httpx_hooks(outgoing)) as client:
                    with mtel.scope(user_id="U7", local="secret", unaccepted="local"):
                        with mtel.scope(post_id="P42", comment_id="中文, = 50%"):
                            result = client.post("/notify/U2").json()
                            assert result == {
                                "user_id": "U7",
                                "comment_id": "中文, = 50%",
                                "post_id": "P42",
                            }
                        assert "post_id" not in mtel.context()
                    assert client.post("/notify/U5").json() == {}
            assert sink.dropped == 0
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
        assert len(record.attributes) == 5
        assert set(attrs) == {
            "mtel.body",
            "mtel.context",
            "mtel.source",
            "code.file.path",
            "code.line.number",
        }
        assert attrs["code.file.path"].string_value == "test_http.py"
        assert attrs["code.line.number"].int_value > 0
        maps = {}
        for field in ("mtel.body", "mtel.context", "mtel.source"):
            assert attrs[field].WhichOneof("value") == "kvlist_value"
            maps[field] = {item.key: item.value for item in attrs[field].kvlist_value.values}
        source = maps["mtel.source"]
        assert source["service"].string_value == "notifications"
        assert source["instance_id"].string_value == "worker-1"
        assert source["component"].string_value.endswith("test_http")
        assert (
            source["location"].string_value == f"test_http.py:{attrs['code.line.number'].int_value}"
        )
        maps_by_event.append(maps)
    context = maps_by_event[0]["mtel.context"]
    assert context["service"].string_value == "inherited"
    assert context["comment_id"].string_value == "中文, = 50%"
    body = maps_by_event[0]["mtel.body"]
    assert body["service"].string_value == "target"
    assert body["recipient_id"].string_value == "U2"
    links = body["meta"].kvlist_value.values[0].value.array_value.values
    assert links[1].int_value == 2
    assert links[2].WhichOneof("value") is None
    assert links[3].string_value == "null"
    assert maps_by_event[1]["mtel.body"] == maps_by_event[1]["mtel.context"] == {}


def test_parallel_requests_and_redirects():
    records = []
    mtel.init("comments", sink=records.append)
    app = FastAPI()
    policy = mtel.Propagation("user_id")
    app.add_middleware(ASGI, propagation=policy)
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
        async with httpx.AsyncClient(
            base_url=base,
            event_hooks=httpx_hooks(policy, asynchronous=True, origin=base),
            follow_redirects=True,
        ) as client:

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
        mount_requests(client, base, mtel.Propagation("product_id"))
        with mtel.scope(product_id="P42", private="never"):
            assert client.get(base + "/local", timeout=5).json() == "product_id=P42"
            assert client.get(base + "/next", timeout=5).json() is None
        assert client.get(base + "/local", timeout=5).json() is None


def test_flask_stream_and_custom_otlp_path():
    app = Flask(__name__)
    policy = mtel.Propagation("post_id")
    app.wsgi_app = WSGI(app.wsgi_app, propagation=policy)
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
            with OTLP(base + "/ingest/logs") as sink, requests.Session() as client:
                mtel.init("comments", sink=sink)
                mount_requests(client, base, policy)
                with mtel.scope(post_id="P42"):
                    response = client.get(base + "/comments", timeout=5)
                    assert response.text == "firstsecond"
        finally:
            server.shutdown()
            thread.join()

    assert sink.dropped == 1
    assert [r.event_name for r in records] == ["comment.sent"]
    attrs = {item.key: item.value for item in records[0].attributes}
    context = {item.key: item.value for item in attrs["mtel.context"].kvlist_value.values}
    assert context["post_id"].string_value == "P42"


def test_otlp_correlates_only_with_an_active_valid_span():
    collector = FastAPI()
    records = []

    @collector.post("/v1/logs")
    async def ingest(request: Request):
        payload = ExportLogsServiceRequest.FromString(await request.body())
        for group in payload.resource_logs:
            for stream in group.scope_logs:
                records.extend(stream.log_records)
        return HTTPResponse(media_type="application/x-protobuf")

    valid = SpanContext(
        trace_id=0x0123456789ABCDEF0123456789ABCDEF,
        span_id=0x0123456789ABCDEF,
        is_remote=True,
        trace_flags=TraceFlags(3),
    )
    invalid = SpanContext(valid.trace_id, 0, False, TraceFlags(1))
    local = {"trace_id": "a" * 32, "span_id": "b" * 16, "trace_flags": "01"}
    with serve(collector) as base, OTLP(base) as sink:
        mtel.init("comments", sink=sink)
        with mtel.scope(**local):
            with use_span(NonRecordingSpan(valid)):
                mtel.event("comment.posted")
            with use_span(NonRecordingSpan(invalid)):
                mtel.event("comment.hidden")
            mtel.event("comment.restored")

    assert sink.dropped == 0
    active, invalid_record, untraced = records
    assert active.trace_id.hex() == "0123456789abcdef0123456789abcdef"
    assert active.span_id.hex() == "0123456789abcdef"
    assert active.flags == 3
    for record in (invalid_record, untraced):
        assert not {"trace_id", "span_id", "flags"} & {
            field.name for field, _ in record.ListFields()
        }
    for record in records:
        attrs = {item.key: item.value for item in record.attributes}
        context = {
            item.key: item.value.string_value for item in attrs["mtel.context"].kvlist_value.values
        }
        assert context == local
