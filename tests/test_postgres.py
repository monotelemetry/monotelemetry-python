import os
from importlib.resources import files

import psycopg
import pytest

import monotelemetry as mtel
from monotelemetry.postgres import PostgresSink


def test_postgres_batch():
    if not (dsn := os.getenv("MTEL_POSTGRES_URL")):
        pytest.skip("MTEL_POSTGRES_URL is unset")
    ddl = files(mtel).joinpath("schemas/postgres/schema.sql").read_text()
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute(ddl.replace("CREATE TABLE", "CREATE TEMP TABLE"))
        with PostgresSink(db, "pg_temp.events") as sink:
            emitter = mtel.Emitter("comments", sink=sink)
            with mtel.scope(user_id="U7"):
                emitter.event("comment.posted", data=["中文", None, True, 42])
            sink.flush()
        row = db.execute(
            "SELECT time, name, body, source->>'service', context FROM events"
        ).fetchone()
        assert row[0].timestamp() > 0
        assert row[1:] == (
            "comment.posted",
            {"data": ["中文", None, True, 42]},
            "comments",
            {"user_id": "U7"},
        )
        with PostgresSink(db, "pg_temp.events") as sink:
            emitter = mtel.Emitter("index", sink=sink)
            emitter.event("index.started")
            emitter.event("index.raw", files=["a\0b"])
            emitter.event("index.finished", text=r"\u0000")
            with pytest.raises(OSError, match="1 invalid or oversized"):
                sink.flush()
            sink.flush()
        assert db.execute(
            "SELECT name, body FROM events WHERE name LIKE 'index.%' ORDER BY name"
        ).fetchall() == [("index.finished", {"text": r"\u0000"}), ("index.started", {})]
        with PostgresSink(db, "pg_temp.missing_table") as sink:
            mtel.Emitter("comments", sink=sink).event("rejected")
            with pytest.raises(OSError, match="unconfirmed"):
                sink.flush()
        assert db.execute("SELECT 1").fetchone() == (1,)
