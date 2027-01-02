import json
import logging
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pytest
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags, use_span

import monotelemetry as mtel
from monotelemetry import opentelemetry as otel
from monotelemetry.duckdb import DuckDBSink
from monotelemetry.tracecontext import TraceIdSink

SCHEMA = files(mtel).joinpath("schemas/duckdb/schema.sql").read_text(encoding="utf-8")
COMMENT = mtel.Event(
    time="2026-05-14T09:14:08.123456789Z",
    name="comment.posted",
    body={
        "mentions": 2,
        "details": [True, None, 2**64 - 1, {"text": "O'Brien 的评论", "score": 0.125}],
    },
    source={
        "service": "comments",
        "component": "publish",
        "node": {"id": 12, "tags": [True, None]},
    },
    context={"user_id": "U7", "post_id": "P42", "comment_id": "C9"},
)


def test_active_trace_survives_database_delivery():
    span = NonRecordingSpan(SpanContext(42, 7, False, TraceFlags(1)))
    with duckdb.connect() as db:
        db.execute(SCHEMA)
        with mtel.init("comments", sink=otel.SpanContextSink(DuckDBSink(db))):
            with use_span(span):
                mtel.event("comment.posted")
                with mtel.scope(trace_id="own"):
                    mtel.event("comment.hidden")
            mtel.event("comment.restored")
        rows = dict(db.execute("SELECT name, context FROM events").fetchall())
        assert rows == {
            "comment.posted": {"trace_id": f"{42:032x}", "span_id": f"{7:016x}"},
            "comment.hidden": {"trace_id": "own"},
            "comment.restored": {},
        }


def test_duckdb_field_queries():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "comments.duckdb"
        with duckdb.connect(path, config={"storage_compatibility_version": "v1.5.0"}) as db:
            db.execute(SCHEMA)
            with closing(DuckDBSink(db)) as sink:
                sink(COMMENT)
        with duckdb.connect(path, read_only=True) as db:
            assert db.execute("""
                SELECT epoch_ns(time), body, source, context FROM events
                WHERE name = 'comment.posted' AND context.comment_id = 'C9'
            """).fetchone() == (
                1_778_750_048_123_456_789,
                COMMENT["body"],
                COMMENT["source"],
                COMMENT["context"],
            )
            assert db.execute("""
                SELECT context.user_id, count_if(context.post_id = 'P42'), sum(body.mentions)
                FROM events
                WHERE name = 'comment.posted' AND source.service = 'comments'
                  AND time >= TIMESTAMP '2026-05-14 09:12:00'
                  AND time < TIMESTAMP '2026-05-14 09:24:00'
                GROUP BY context.user_id, date_trunc('minute', time)
            """).fetchall() == [("U7", 1, 2)]


def test_duckdb_json_in_caller_transaction():
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'America/Los_Angeles'")
        db.execute("""
            CREATE TEMP TABLE "select" (
                name VARCHAR, time TIMESTAMPTZ, body JSON, source JSON, context JSON
            )
        """)
        db.begin()
        with closing(DuckDBSink(db, "temp.main.select")) as sink:
            sink(COMMENT)
        [row] = db.execute('SELECT epoch_us(time), body, source, context FROM "select"').fetchall()
        assert row[0] == 1_778_750_048_123_456
        assert [json.loads(value) for value in row[1:]] == [
            COMMENT["body"],
            COMMENT["source"],
            COMMENT["context"],
        ]
        db.rollback()
        assert db.execute('SELECT * FROM "select"').fetchall() == []


def test_duckdb_recovers_after_failed_batches(capfd, caplog):
    with duckdb.connect() as db:
        sink = DuckDBSink(db)
        with mtel.init("notifications", service_version="2.4.0", sink=sink) as app:
            sink(COMMENT)
            app.flush()
            message = capfd.readouterr().err
            assert "DuckDBSink" in message and "table does not exist" in message
            assert COMMENT["name"] not in message
            db.execute(SCHEMA)
            db.execute("CREATE UNIQUE INDEX event_names ON events (name)")
            sink(COMMENT)
            sink(COMMENT)
            app.flush()
            assert "ConstraintException" in capfd.readouterr().err
            assert "DuckDBSink" not in caplog.text
            with mtel.scope(comment_id="C9"):
                mtel.event("notification.sent", recipient_id="U2")
        assert db.execute("""
            SELECT name, body.recipient_id, body.reason, source.service_version FROM events
            WHERE context.comment_id = 'C9'
        """).fetchall() == [("notification.sent", "U2", None, "2.4.0")]


def test_emitter_drains_filtered_outputs_and_preserves_exceptions():
    calls = 0

    def alternate(name):
        nonlocal calls
        calls += 1
        return calls % 2 == 1

    with duckdb.connect() as db:
        db.execute(SCHEMA)
        db.execute("CREATE TABLE incomplete (name VARCHAR)")
        bad = DuckDBSink(db, "incomplete")
        good = mtel.FilterSink.by_name(DuckDBSink(db), alternate)
        app = mtel.init("worker", sink=mtel.MultiSink(bad, TraceIdSink(good)))
        for index in range(6):
            mtel.event("task.failed", index=index, error=TimeoutError("offline"))
        app.flush()
        assert calls == 6
        assert db.execute("""
            SELECT body.index, body.error.exc_type, body.error.exc_message FROM events ORDER BY 1
        """).fetchall() == [(i, "TimeoutError", "offline") for i in (0, 2, 4)]
        app.event("task.finished", index=6)
        app.close()
        assert db.execute("SELECT count(*) FROM events").fetchone() == (4,)


def test_closed_database_does_not_hide_application_errors():
    db = duckdb.connect()
    db.close()
    with mtel.Emitter("comments", sink=DuckDBSink(db)) as app:
        app.event("comment.posted")
    with (
        pytest.raises(ValueError, match="application"),
        mtel.Emitter("comments", sink=DuckDBSink(db)) as app,
    ):
        app.event("comment.posted")
        raise ValueError("application")


def test_invalid_events_report_a_reason_without_body_data(capfd, caplog):
    with duckdb.connect() as db:
        db.execute(SCHEMA)
        sink = DuckDBSink(db)
        app = mtel.init("comments", sink=sink)
        app.event("comment.posted", value={("invalid",): 1}, text="private data")
        message = capfd.readouterr().err
        assert "JSON encoding failed" in message and "private data" not in message
        app.flush()
        assert not caplog.records
        app.event("comment.posted", value=1, score=float("nan"))
        app.close()
        assert db.execute("SELECT body FROM events ORDER BY time").fetchall() == [
            ({"value": None, "text": "private data"},),
            ({"value": 1, "score": None},),
        ]


def test_emitter_exit_reports_filter_failure_and_finishes_other_sinks(capfd):
    def reject(event):
        raise LookupError("filter failed")

    with duckdb.connect() as db:
        db.execute(SCHEMA)
        outputs = mtel.MultiSink(mtel.FilterSink.by_event(DuckDBSink(db), reject), DuckDBSink(db))
        with mtel.init("files", sink=outputs):
            mtel.event("file.uploaded")
        assert "LookupError" in capfd.readouterr().err
        assert db.execute("SELECT name FROM events").fetchall() == [("file.uploaded",)]


def test_default_emitter_is_released_when_its_sink_closes(capfd):
    events = []
    handler = mtel.LoggingHandler()
    record = logging.makeLogRecord({"msg": "file ready"})
    with duckdb.connect() as db:
        db.execute(SCHEMA)
        with mtel.init("uploads", sink=mtel.MultiSink(DuckDBSink(db), events.append)) as app:
            mtel.event("file.uploaded")
        app.event("file.closed")
        assert "emitter is closed" in capfd.readouterr().err
        handler.handle(record)
        mtel.event("file.orphaned")
        with mtel.init("indexer", sink=DuckDBSink(db)):
            handler.handle(record)
            mtel.event("file.indexed")
        assert [event["name"] for event in events] == ["file.uploaded"]
        assert db.execute("SELECT source.service, name FROM events ORDER BY name").fetchall() == [
            ("indexer", "file.indexed"),
            ("uploads", "file.uploaded"),
            ("indexer", "log"),
        ]


@pytest.mark.parametrize("close_default_first", [True, False])
def test_shared_database_sink_stays_open_for_the_last_emitter(close_default_first, capfd):
    with duckdb.connect() as db:
        db.execute(SCHEMA)
        sink = DuckDBSink(db)
        app = mtel.init("uploads", service_version="2.4.1", sink=sink)
        worker = mtel.Emitter(
            "indexer",
            sink=mtel.MultiSink(TraceIdSink(sink), mtel.FilterSink.by_name(sink, lambda _: False)),
        )
        first, last = (app, worker) if close_default_first else (worker, app)
        with mtel.scope(file_id="F42"):
            worker.event("file.indexed")
            worker.flush()
            assert db.execute("SELECT name FROM events").fetchall() == [("file.indexed",)]
            mtel.event("file.uploaded")
            first.close()
            first.close()
            assert db.execute("SELECT count(*) FROM events").fetchone() == (2,)
            last.event("file.updated")
            last.close()
        assert not capfd.readouterr().err
        rows = db.execute("SELECT name, context.file_id FROM events ORDER BY name").fetchall()
        assert rows == [("file.indexed", "F42"), ("file.updated", "F42"), ("file.uploaded", "F42")]
        assert db.execute("""
            SELECT source.service_version FROM events WHERE name = 'file.uploaded'
        """).fetchone() == ("2.4.1",)
        sink(COMMENT)
        sink.flush()
        assert db.execute("SELECT count(*) FROM events").fetchone() == (3,)


def test_auto_create_preserves_existing_table():
    with duckdb.connect() as db:
        db.execute("CREATE SCHEMA logs")
        with pytest.raises(TypeError, match="auto_create_table"):
            DuckDBSink(db, "logs.custom", auto_create_table="false")
        for name in ("first", "second"):
            with mtel.Emitter(
                "test", sink=DuckDBSink(db, "logs.custom", auto_create_table=True)
            ) as app:
                app.event(name)
            comment = db.execute(
                "SELECT comment FROM duckdb_tables() WHERE schema_name='logs' AND table_name='custom'"
            ).fetchone()
            expected = "One row per MonoTelemetry event" if name == "first" else "custom"
            assert comment == (expected,)
            db.execute("COMMENT ON TABLE logs.custom IS 'custom'")
        assert db.execute("SELECT name FROM logs.custom ORDER BY name").fetchall() == [
            ("first",),
            ("second",),
        ]


def test_concurrent_table_creation():
    with duckdb.connect() as db:

        def open_sink():
            with db.cursor() as conn:
                DuckDBSink(conn, auto_create_table=True).close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(open_sink)
            second = pool.submit(open_sink)
            first.result()
            second.result()
        assert db.execute("SELECT count(*) FROM events").fetchone() == (0,)
