import json
from unittest.mock import Mock

import pytest
from google.cloud.bigquery import Client

import monotelemetry as mtel
from monotelemetry.bigquery import BigQuerySink


def test_bigquery_json_and_row_errors():
    client = Mock(spec=Client)
    client.insert_rows_json.side_effect = [[], [{"index": 0, "errors": [{"reason": "invalid"}]}]]
    with pytest.raises(ValueError):
        BigQuerySink(client, "events")
    with BigQuerySink(client, "demo-project.data.events") as sink:
        emitter = mtel.Emitter("comments", sink=sink)
        with mtel.scope(user_id="U7"):
            emitter.event("comment.posted", data=["中文", None, True, 42])
        sink.flush()
        table, rows = client.insert_rows_json.call_args.args
        assert table == "demo-project.data.events"
        assert rows[0]["name"] == "comment.posted"
        assert json.loads(rows[0]["context"]) == {"user_id": "U7"}
        assert json.loads(rows[0]["body"]) == {"data": ["中文", None, True, 42]}
        assert json.loads(rows[0]["source"])["service"] == "comments"
        emitter.event("rejected")
        with pytest.raises(OSError, match="unconfirmed"):
            sink.flush()


def test_emulator():
    import os
    import uuid

    from google.auth.credentials import AnonymousCredentials

    if not (endpoint := os.getenv("MTEL_BIGQUERY_EMULATOR")):
        pytest.skip("MTEL_BIGQUERY_EMULATOR is unset")
    key = uuid.uuid4().hex
    with Client(
        project="mtel-local",
        credentials=AnonymousCredentials(),
        client_options={"api_endpoint": endpoint},
    ) as db:
        with BigQuerySink(db, "mtel-local.telemetry.events") as sink:
            with mtel.scope(request_id=key):
                mtel.Emitter("python", sink=sink).event("comment.posted", data=["中文", True, 42])
            sink.flush()
        sql = f"""
            SELECT time, name, JSON_VALUE(source, '$.service'), JSON_QUERY(body, '$.data')
            FROM telemetry.events WHERE JSON_VALUE(context, '$.request_id') = '{key}'
        """
        (row,) = db.query(sql, retry=None, timeout=5).result(timeout=5)
        assert row[0].timestamp() > 0
        assert row[1:] == ("comment.posted", "python", ["中文", True, 42])
