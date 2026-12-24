import json
import os
from importlib.resources import files
from uuid import uuid4

import pytest
from clickhouse_connect import get_client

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
            "items": [{"a": 1}, {"b": 2}],
            "mixed": [0.125, 9007199254740993],
            "details": [True, None, {"text": "a'b\n雪", "at": "2026-05-14T09:14:08.120123456Z"}],
        },
    )
    with ClickHouseSink(client) as sink:
        sink(comment)
        mtel.init("notifications", version="2.4.1", sink=sink)
        with mtel.scope(**comment["context"]):
            mtel.event("notification.sent", recipient_id="U2")
        assert sink.flush()
    assert sink.dropped == 0
    time_ns, fields, payload, mentions = client.query("""
        SELECT toUnixTimestamp64Nano(time), context, body, JSONExtractUInt(body, 'mentions')
        FROM events
        WHERE name = 'comment.posted' AND context['user_id'] = 'U7'
    """).first_row
    assert time_ns == 1_778_750_048_120_123_456
    assert fields == comment["context"]
    assert json.loads(payload) == comment["body"]
    assert mentions == 2
    assert client.query("""
        SELECT name, JSONExtractString(body, 'recipient_id'),
               JSONExtract(body, 'reason', 'Nullable(String)'), source['version']
        FROM events
        WHERE context['comment_id'] = 'C9' AND source['service'] = 'notifications'
    """).result_rows == [("notification.sent", "U2", None, "2.4.1")]


def test_clickhouse_missing_table(client):
    table = f"missing_{uuid4().hex}"
    with ClickHouseSink(client, f"default.{table}") as sink:
        mtel.init("comments", sink=sink)
        mtel.event("comment.posted", mentions=2)
        assert not sink.flush()
    assert sink.dropped == 1
    assert (
        client.command("EXISTS TABLE default.{table:Identifier}", parameters={"table": table}) == 0
    )
