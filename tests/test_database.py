import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import MagicMock, Mock

import pytest
from google.cloud.bigquery import Client
from psycopg import Connection
from psycopg.errors import DeadlockDetected, SerializationFailure

import monotelemetry as mtel
from monotelemetry.bigquery import BigQuerySink
from monotelemetry.postgres import PostgresSink


def test_worker_recursion_reaches_thread_hook_and_releases_flush(monkeypatch, capfd):
    stopped = Event()
    failures = []

    def report(args):
        failures.append(args.exc_type)
        stopped.set()

    monkeypatch.setattr("threading.excepthook", report)
    db = MagicMock(spec=Connection)
    db.cursor.side_effect = RecursionError()
    sink = PostgresSink(db, max_queue_size=1)
    with mtel.Emitter(sink=sink) as app:
        app.event("saved")
        assert stopped.wait(5)
        app.event("late")
        sink.flush(timeout_millis=0)
    assert failures == [RecursionError]
    assert db.cursor.call_count == 1
    message = capfd.readouterr().err
    assert "sink is closed" in message and "timed out" not in message


def test_slow_writer_bounds_bytes_and_releases_capacity(capfd):
    written = []
    started, resume = Event(), Event()

    def insert(table, rows, **kwargs):
        started.set()
        if not resume.wait(5):
            raise TimeoutError
        written.extend(json.loads(row["body"])["n"] for row in rows)
        return []

    client = Mock(spec=Client)
    client.insert_rows_json.side_effect = insert
    sink = BigQuerySink(client, "demo.app.events", max_buffered_bytes=512)
    with mtel.Emitter("files", sink=sink) as app:
        app.event("saved", n=1, data="x" * 200)
        try:
            assert started.wait(5)
            app.event("saved", n=2, data="x" * 200)
            app.event("saved", n=3, data="x" * 512)
        finally:
            resume.set()
        app.flush()
        app.event("saved", n=4, data="x" * 200)
    sink(mtel.Event(time="2026-01-01T00:00:00Z", name="late", body={}, source={}, context={}))
    assert written == [1, 4]
    message = capfd.readouterr().err
    assert "queue is full (byte limit)" in message
    assert "oversized event" in message
    assert "sink is closed" in message


@pytest.mark.parametrize("error", [DeadlockDetected, SerializationFailure, TimeoutError])
def test_only_confirmed_rollbacks_are_retried(error, capfd):
    db = MagicMock(spec=Connection)
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.rowcount = 2
    cursor.execute.side_effect = [error("private data"), error("private data"), None]
    with mtel.Emitter("files", sink=PostgresSink(db)) as app:
        app.event("saved", n=1)
        app.event("saved", n=2)
    message = capfd.readouterr().err
    if error is TimeoutError:
        assert cursor.execute.call_count == 1
        assert "write timed out" in message and "batch size: 2" in message
        assert "private data" not in message
    else:
        assert cursor.execute.call_count == 3
        assert not message
    for call in cursor.execute.call_args_list:
        rows = json.loads(call.args[1][0])
        assert [row["body"]["n"] for row in rows] == [1, 2]


def test_postgres_reports_a_deadlock_only_after_retrying(capfd):
    db = MagicMock(spec=Connection)
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.execute.side_effect = DeadlockDetected("private data")
    with mtel.Emitter("files", sink=PostgresSink(db)) as app:
        app.event("saved")
    assert cursor.execute.call_count == 3
    message = capfd.readouterr().err
    assert "deadlock after retries, SQLSTATE 40P01" in message
    assert "batch size: 1" in message and "private data" not in message


def test_repeated_write_failure_reports_once_across_batch_sizes(capfd):
    client = Mock(spec=Client)
    client.insert_rows_json.side_effect = ConnectionRefusedError("private data")
    with mtel.Emitter("files", sink=BigQuerySink(client, "demo.app.events")) as app:
        app.event("saved", n=1)
        app.flush()
        app.event("saved", n=2)
        app.event("saved", n=3)
    assert [len(call.args[1]) for call in client.insert_rows_json.call_args_list] == [1, 2]
    message = capfd.readouterr().err
    assert message.count("BigQuerySink batch write failed") == 1
    assert "connection refused" in message and "batch size: 1" in message
    assert "private data" not in message


@pytest.mark.parametrize("action", ["flush", "close"])
def test_emitter_waits_for_writer_after_explicit_flush_deadline(action):
    started, release = Event(), Event()
    written = []

    def insert(table, rows, **kwargs):
        started.set()
        if not release.wait(5):
            raise TimeoutError
        written.extend(rows)
        return []

    client = Mock(spec=Client)
    client.insert_rows_json.side_effect = insert
    sink = BigQuerySink(client, "demo.app.events")
    with mtel.Emitter("uploads", sink=sink) as app, ThreadPoolExecutor() as pool:
        app.event("file.uploaded")
        try:
            sink.flush(timeout_millis=1)
            assert started.wait(2)
            future = pool.submit(getattr(app, action))
            with pytest.raises(TimeoutError):
                future.result(timeout=0.05)
        finally:
            release.set()
        future.result(timeout=2)
        assert len(written) == 1
