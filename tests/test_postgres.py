import os
from importlib.resources import files

import psycopg
import pytest
from psycopg_pool import ConnectionPool

import monotelemetry as mtel
from monotelemetry.postgres import PostgresSink


def test_postgres_batch(capfd):
    if not (dsn := os.getenv("MTEL_POSTGRES_URL")):
        pytest.skip("MTEL_POSTGRES_URL is unset")
    with psycopg.connect(dsn, autocommit=True) as db:
        with mtel.Emitter(
            "comments", sink=PostgresSink(db, "pg_temp.events", auto_create_table=True)
        ) as emitter:
            with mtel.scope(user_id="U7"):
                emitter.event("comment.posted", data=["中文", None, True, 42])
            emitter.flush()
        row = db.execute(
            "SELECT time, name, body, source->>'service', context FROM events"
        ).fetchone()
        assert row is not None
        assert row[0].timestamp() > 0
        assert row[1:] == (
            "comment.posted",
            {"data": ["中文", None, True, 42]},
            "comments",
            {"user_id": "U7"},
        )
        with mtel.Emitter(
            "index", sink=PostgresSink(db, "pg_temp.events", auto_create_table=True)
        ) as emitter:
            emitter.event("index.started")
            emitter.event("index.raw", files=["a\0b"])
            emitter.event("index.finished", text=r"\u0000")
            emitter.flush()
            assert "NUL in JSON string" in capfd.readouterr().err
            emitter.flush()
        assert db.execute(
            "SELECT name, body FROM events WHERE name LIKE 'index.%' ORDER BY name"
        ).fetchall() == [("index.finished", {"text": r"\u0000"}), ("index.started", {})]
        with mtel.Emitter("comments", sink=PostgresSink(db, "pg_temp.missing_table")) as emitter:
            emitter.event("rejected")
            emitter.flush()
            assert "table does not exist" in capfd.readouterr().err
        assert db.execute("SELECT 1").fetchone() == (1,)


def test_postgres_returns_connection_after_each_batch():
    if not (dsn := os.getenv("MTEL_POSTGRES_URL")):
        pytest.skip("MTEL_POSTGRES_URL is unset")
    ddl = files(mtel).joinpath("schemas/postgres/schema.sql").read_bytes()
    with ConnectionPool(dsn, min_size=1, max_size=1, timeout=3) as pool:
        with pool.connection() as db:
            db.execute(ddl.replace(b"CREATE TABLE", b"CREATE TEMP TABLE"))
        with mtel.Emitter("files", sink=PostgresSink(pool, "pg_temp.events")) as app:
            with app.scope(file_id="F42"):
                mtel.event("file.saved")
            app.flush()
            with pool.connection() as db:
                row = db.execute("SELECT name, context->>'file_id' FROM events").fetchone()
                assert row == ("file.saved", "F42")


def test_existing_postgres_table_keeps_comment_and_indexes():
    if not (dsn := os.getenv("MTEL_POSTGRES_URL")):
        pytest.skip("MTEL_POSTGRES_URL is unset")
    with psycopg.connect(dsn) as db:
        PostgresSink(db, "pg_temp.events", auto_create_table=True).close()
        db.execute("COMMENT ON TABLE pg_temp.events IS 'ours'")
        PostgresSink(db, "pg_temp.events", auto_create_table=True).close()
        assert db.execute(
            "SELECT obj_description('pg_temp.events'::regclass, 'pg_class'), count(*) "
            "FROM pg_index WHERE indrelid = 'pg_temp.events'::regclass"
        ).fetchone() == ("ours", 2)
