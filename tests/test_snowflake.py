import gzip
import json
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from snowflake.connector import connect

import monotelemetry as mtel
from monotelemetry.snowflake import SnowflakeSink


@pytest.fixture
def warehouse(monkeypatch):
    queries = []
    inserted = {
        "name": "number of rows inserted",
        "type": "fixed",
        "length": None,
        "precision": 38,
        "scale": 0,
        "nullable": False,
    }

    class Warehouse(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            response = {"success": True, "data": {}}
            if self.path.startswith("/session/v1/login-request"):
                response["data"] = {
                    "sessionId": 1,
                    "token": "test-session",
                    "masterToken": "test-master",
                }
            elif self.path.startswith("/queries/v1/query-request"):
                if self.headers.get("Content-Encoding") == "gzip":
                    payload = gzip.decompress(payload)
                query = json.loads(payload)
                queries.append(query)
                table = query.get("bindings", {}).get("1", {}).get("value")
                if table == "analytics.public.missing":
                    response = {
                        "success": False,
                        "code": "002003",
                        "message": "Unknown table for test-session",
                    }
                else:
                    response["data"] = {
                        "statementTypeId": 0x3100,
                        "rowtype": [inserted],
                        "rowset": [["0" if table == "empty" else "2"]],
                        "total": 1,
                    }
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(response).encode())

    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    with ThreadingHTTPServer(("127.0.0.1", 0), Warehouse) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            connection = connect(
                account="local",
                user="local",
                password="test-password",
                host="127.0.0.1",
                port=server.server_port,
                protocol="http",
                enable_server_session_keep_alive_auto_detection=False,
                login_timeout=5,
            )
            with closing(connection):
                yield connection, queries
        finally:
            server.shutdown()
            thread.join()


def test_snowflake_events(warehouse):
    connection, queries = warehouse
    event = mtel.Event(
        time="2026-05-14T09:14:08.123456789Z",
        name="comment.posted",
        body={"mentions": 2, "details": [True, None, {"text": "O'Brien 的评论 50%"}]},
        source={"service": "comments", "service_version": "2.4.1"},
        context={"user_id": "U7", "comment_id": "C9"},
    )
    sink = SnowflakeSink(connection, auto_create_table=True)
    with mtel.init("notifications", sink=sink):
        sink(event)
        with mtel.scope(comment_id="C9"):
            mtel.event("notification.sent", recipient_id="U2")
    assert not connection.is_closed()
    [create, query] = queries
    assert create["sqlText"].startswith("CREATE TABLE IF NOT EXISTS IDENTIFIER(?)")
    assert "One row per MonoTelemetry event" in create["sqlText"]
    assert create["bindings"]["1"]["value"] == "events"
    sql = " ".join(query["sqlText"].split())
    assert sql.startswith("INSERT INTO IDENTIFIER(?) (time, name, body, source, context)")
    assert """TO_TIMESTAMP_NTZ(value:time::STRING, 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"')""" in sql
    assert "value:name::STRING, value:body, value:source, value:context" in sql
    assert "FLATTEN(INPUT => PARSE_JSON(?))" in sql
    assert "comment.posted" not in sql
    assert query["bindings"]["1"] == {"type": "TEXT", "value": "events"}
    comment, notification = json.loads(query["bindings"]["2"]["value"])
    assert comment == event
    assert list(notification) == ["time", "name", "body", "source", "context"]
    assert notification["name"] == "notification.sent"
    assert notification["source"]["service"] == "notifications"
    assert notification["context"] == {"comment_id": "C9"}
    assert notification["body"] == {"recipient_id": "U2"}


def test_snowflake_refused_and_unconfirmed_writes(capfd, warehouse, caplog):
    connection, queries = warehouse
    tables = ["analytics.public.missing", "empty"]
    for table in tables:
        with mtel.Emitter("notifications", sink=SnowflakeSink(connection, table)) as app:
            app.event("notification.sent", recipient_id="U2")
            app.flush()
            assert "SnowflakeSink batch write failed" in capfd.readouterr().err
        assert not connection.is_closed()
    assert [q["bindings"]["1"]["value"] for q in queries] == tables
    for secret in ("test-password", "test-session", "test-master"):
        assert secret not in caplog.text
