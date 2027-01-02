import gzip
import json
from contextlib import contextmanager
from importlib.resources import files
from threading import Event

import httpx
import pytest
from pyscopedb import APIError, Client

import monotelemetry as mtel
from monotelemetry.scopedb import ScopeDBSink


@contextmanager
def scopedb(handler):
    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as http,
        Client("https://scopedb.test", api_key="test-only", http_client=http) as client,
    ):
        yield client


def test_scopedb_ingest():
    requests = []
    received = []

    def ingest(request):
        requests.append((request.method, request.url.path))
        mtel.event("http.request")
        lines = gzip.decompress(request.content).splitlines()
        received.extend(json.loads(line) for line in lines)
        return httpx.Response(200, json={"num_rows_inserted": len(lines)})

    catalog = json.loads(files(mtel).joinpath("schemas/scopedb/catalog.json").read_bytes())
    with scopedb(ingest) as client:
        with mtel.init(
            "comments",
            service_version="2.4.1",
            sink=ScopeDBSink(client, f"analytics.app.{catalog['name']}"),
        ) as app:
            details = {"ids": [1, 2**64 - 1, -(2**63)], "values": [True, None, "雪", 0.25]}
            with mtel.scope(comment_id="C9", user_id="U7"):
                mtel.event("comment.posted", mentions=2, details=details)
            details["ids"].clear()
            app.flush()
            mtel.event("comment.saved")
        with mtel.Emitter("notifications", sink=ScopeDBSink(client)) as other:
            other.event("notification.sent", recipient_id="U2")
    custom = "/v1/catalog/databases/analytics/schemas/app/tables/events/ingest"
    default = "/v1/catalog/databases/scopedb/schemas/public/tables/events/ingest"
    assert requests == [("POST", custom), ("POST", custom), ("POST", default)]
    assert [row["name"] for row in received] == [
        "comment.posted",
        "comment.saved",
        "notification.sent",
    ]
    first = received[0]
    assert set(first) == {column["name"] for column in catalog["columns"]}
    assert first["time"].endswith("Z") and len(first["time"]) == 30
    assert first["source"]["service"] == "comments"
    assert first["source"]["service_version"] == "2.4.1"
    assert first["source"]["code_location"].startswith("test_scopedb.py:")
    assert first["context"] == {"comment_id": "C9", "user_id": "U7"}
    assert first["body"] == {
        "mentions": 2,
        "details": {"ids": [1, str(2**64 - 1), -(2**63)], "values": [True, None, "雪", 0.25]},
    }
    assert received[1]["context"] == {}


def test_scopedb_reports_refused_and_unconfirmed_writes_without_retrying(capfd, caplog):
    requests = []

    def ingest(request):
        requests.append((request.method, request.url.path))
        if len(requests) == 1:
            error = {"code": "not_found", "message": "missing table for test-only"}
            return httpx.Response(404, json={"error": error})
        return httpx.Response(200, json={"num_rows_inserted": 0})

    with scopedb(ingest) as client:
        app = mtel.init("comments", sink=ScopeDBSink(client, "missing"))
        mtel.event("refused")
        app.flush()
        assert "HTTP 404" in capfd.readouterr().err
        mtel.event("unconfirmed")
        app.close()
        assert "ScopeDBSink batch write failed" in capfd.readouterr().err
        app.close()
        mtel.event("closed")
    path = "/v1/catalog/databases/scopedb/schemas/public/tables/missing/ingest"
    assert requests == [("POST", path), ("POST", path)]
    assert "test-only" not in caplog.text


def test_scopedb_slow_server_and_bounded_queue(capfd, caplog):
    for capacity in (3, 2048):
        exercise_bounded_queue(capacity)
    message = capfd.readouterr().err
    assert message.count("timed out waiting for pending writes") == 1
    assert message.count("queue is full") == 1
    assert "ScopeDBSink" not in caplog.text


def exercise_bounded_queue(capacity):
    started = Event()
    release = Event()
    received = []

    def ingest(request):
        started.set()
        release.wait(5)
        lines = gzip.decompress(request.content).splitlines()
        received.extend(json.loads(line)["body"]["index"] for line in lines)
        return httpx.Response(200, json={"num_rows_inserted": len(lines)})

    with scopedb(ingest) as client:
        sink = ScopeDBSink(client, max_queue_size=capacity)
        with mtel.init("comments", sink=sink) as app:
            mtel.event("queued", index=0)
            try:
                assert started.wait(3)
                sink.flush(timeout_millis=1)
                for index in range(1, capacity + 2):
                    mtel.event("queued", index=index)
            finally:
                release.set()
            app.flush()
            assert received == list(range(capacity + 1))
            mtel.event("recovered", index=capacity + 2)
            app.flush()
            assert received[-1] == capacity + 2


@pytest.mark.parametrize("race", [False, True])
def test_scopedb_creates_only_missing_tables(race):
    requests = []
    current = None

    def catalog(request):
        nonlocal current
        assert request.url.path == "/v1/catalog/databases/db/schemas/app/tables/custom"
        requests.append(request.method)
        if request.method == "GET":
            if current is not None:
                return httpx.Response(200, json=current, headers={"etag": '"8"'})
            error = {"code": "not_found", "message": "absent"}
            return httpx.Response(404, json={"error": error})
        assert request.method == "PUT"
        definition = json.loads(request.content)
        assert definition["name"] == "custom"
        assert definition["comment"] == "One row per MonoTelemetry event"
        assert definition["columns"][2]["indexes"] == [{"type": "search"}]
        change = {"before": None, "after": definition, "destructive": False}
        if request.url.params.get("dry_run") == "true":
            return httpx.Response(200, json=change, headers={"etag": '"7"'})
        assert request.headers["if-match"] == '"7"'
        if race:
            current = {"name": "custom", "comment": "someone else's table"}
            error = {"code": "precondition_failed", "message": "changed"}
            return httpx.Response(412, json={"error": error})
        current = definition
        return httpx.Response(200, json=change, headers={"etag": '"8"'})

    with scopedb(catalog) as client:
        for _ in range(2):
            ScopeDBSink(client, "db.app.custom", auto_create_table=True).close()
    assert requests == ["GET", "PUT", "PUT", "GET"] + (["GET"] if race else [])


def test_scopedb_does_not_replay_uncertain_table_creation():
    requests = []

    def catalog(request):
        requests.append(request.method)
        if request.method == "GET":
            error = {"code": "not_found", "message": "absent"}
            return httpx.Response(404, json={"error": error})
        if request.url.params.get("dry_run") == "true":
            plan = {"before": None, "after": json.loads(request.content), "destructive": False}
            return httpx.Response(200, json=plan, headers={"etag": '"7"'})
        return httpx.Response(412, json={"error": {"code": "precondition_failed"}})

    with scopedb(catalog) as client, pytest.raises(APIError) as caught:
        ScopeDBSink(client, auto_create_table=True)
    assert caught.value.outcome == "unknown"
    assert requests == ["GET", "PUT", "PUT"]
