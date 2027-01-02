import json
from unittest.mock import Mock

import pytest
from google.cloud.bigquery import Client

import monotelemetry as mtel
from monotelemetry.bigquery import BigQuerySink


def test_bigquery_json_and_row_errors(capfd):
    client = Mock(spec=Client)
    client.insert_rows_json.side_effect = [[], [{"index": 0, "errors": [{"reason": "invalid"}]}]]
    with pytest.raises(ValueError):
        BigQuerySink(client, "events")
    with mtel.Emitter("comments", sink=BigQuerySink(client, "demo-project.data.events")) as emitter:
        with mtel.scope(user_id="U7"):
            emitter.event("comment.posted", data=["中文", None, True, 42])
        emitter.flush()
        table, rows = client.insert_rows_json.call_args.args
        assert table == "demo-project.data.events"
        assert rows[0]["name"] == "comment.posted"
        assert json.loads(rows[0]["context"]) == {"user_id": "U7"}
        assert json.loads(rows[0]["body"]) == {"data": ["中文", None, True, 42]}
        assert json.loads(rows[0]["source"])["service"] == "comments"
        emitter.event("rejected")
        emitter.flush()
        assert "BigQuerySink batch write failed" in capfd.readouterr().err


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
        table = f"mtel-local.telemetry.events_{key}"
        BigQuerySink(db, table, auto_create_table=True).close()
        metadata = db.get_table(table)
        assert metadata.description == "One row per MonoTelemetry event"
        metadata.description = "custom"
        db.update_table(metadata, ["description"])
        with (
            mtel.Emitter("python", sink=BigQuerySink(db, table, auto_create_table=True)) as emitter,
            mtel.scope(request_id=key),
        ):
            emitter.event("comment.posted", data=["中文", True, 42])
        assert db.get_table(table).description == "custom"
        sql = f"""
            SELECT time, name, JSON_VALUE(source, '$.service'), JSON_QUERY(body, '$.data')
            FROM `{table}` WHERE JSON_VALUE(context, '$.request_id') = '{key}'
        """
        (row,) = db.query(sql, timeout=5).result(timeout=5)
        assert row[0].timestamp() > 0
        assert row[1:] == ("comment.posted", "python", ["中文", True, 42])


def test_oversized_rows_do_not_discard_neighbors_or_send_empty_batches(capfd):
    client = Mock(spec=Client)
    client.insert_rows_json.return_value = []
    text = "x" * 10_000_000
    with mtel.Emitter(sink=BigQuerySink(client, "demo-project.data.events")) as app:
        app.event("before")
        app.event("oversized", text=text)
        app.event("after")
        app.flush()
        app.event("oversized", text=text)
    batches = [call.args[1] for call in client.insert_rows_json.call_args_list]
    assert all(batches)
    assert [row["name"] for batch in batches for row in batch] == ["before", "after"]
    assert capfd.readouterr().err.count("oversized event") == 1
