import json
import os
from importlib.resources import files
from unittest.mock import Mock
from uuid import uuid4

import pytest
from clickhouse_connect import get_client
from clickhouse_connect.driver.client import Client

import monotelemetry as mtel
from monotelemetry.clickhouse import ClickHouseSink


@pytest.fixture
def client():
    port = os.getenv("MTEL_CLICKHOUSE_PORT")
    if not port:
        pytest.skip("Set MTEL_CLICKHOUSE_PORT to a local ClickHouse HTTP port")
    with get_client(host="127.0.0.1", port=int(port)) as client:
        yield client


def test_clickhouse_events(client):
    schema = files(mtel).joinpath("schemas/clickhouse/schema.sql").read_text(encoding="utf-8")
    client.command(schema.replace("CREATE TABLE", "CREATE TEMPORARY TABLE"))
    comment = mtel.Event(
        time="2026-05-14T09:14:08.120123456Z",
        name="comment.posted",
        source={"service": "comments"},
        context={"comment_id": "C9", "user_id": "U7", "post_id": "P42"},
        body={
            "mentions": 2,
            "reference": "001",
            "empty": {},
            "trace.id": "literal",
            "trace": {"id": "nested"},
            "not_set": None,
            "items": [{"a": 1}, {"b": 2}],
            "mixed": [0.125, 42],
            "details": [True, None, {"text": "a'b\n雪", "at": "2026-05-14T09:14:08.120123456Z"}],
        },
    )
    sink = ClickHouseSink(client)
    with mtel.init(
        "notifications", version="2.4.1", process_id=7, node={"primary": True}, sink=sink
    ):
        sink(comment)
        with mtel.scope(**comment["context"]):
            mtel.event("notification.sent", recipient_id="U2")
    time_ns, fields, payload, mentions = client.query("""
        SELECT toUnixTimestamp64Nano(time), context, toJSONString(body), body.mentions.:Int64
        FROM events
        WHERE name = 'comment.posted' AND context['user_id'] = 'U7'
        SETTINGS json_type_escape_dots_in_keys = 1, output_format_json_quote_64bit_integers = 0
    """).first_row
    assert time_ns == 1_778_750_048_120_123_456
    assert fields == comment["context"]
    assert json.loads(payload) == {
        k: v for k, v in comment["body"].items() if k not in ("empty", "not_set")
    }
    assert mentions == 2
    assert client.query("""
        SELECT name, body.recipient_id.:String, body.reason.:String, source.version.:String,
               source.process_id.:Int64, source.node.primary.:Bool
        FROM events
        WHERE context['comment_id'] = 'C9' AND source.service.:String = 'notifications'
    """).result_rows == [("notification.sent", "U2", None, "2.4.1", 7, True)]


def test_clickhouse_missing_table(client):
    table = f"missing_{uuid4().hex}"
    with mtel.init("comments", sink=ClickHouseSink(client, f"default.{table}")) as app:
        mtel.event("comment.posted", mentions=2)
        with pytest.raises(OSError, match="unconfirmed"):
            app.flush()
    assert (
        client.command("EXISTS TABLE default.{table:Identifier}", parameters={"table": table}) == 0
    )


def test_delivery_report_includes_rejection_and_write_timeout_once(caplog):
    client = Mock(spec=Client)
    client.raw_insert.side_effect = TimeoutError("private address")
    with mtel.Emitter("comments", sink=ClickHouseSink(client)) as app:
        app.event("comment.invalid", value=float("nan"))
        app.event("comment.posted")
        with pytest.raises(OSError) as failure:
            app.flush()
        message = str(failure.value)
        assert "1 invalid or oversized" in message
        assert "1 unconfirmed (TimeoutError)" in message
        assert "private address" not in message
        assert not caplog.records
        app.flush()
