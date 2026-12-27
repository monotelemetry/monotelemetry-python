from contextlib import nullcontext

from psycopg import Connection, sql
from psycopg.errors import DeadlockDetected, SerializationFailure
from psycopg_pool import ConnectionPool

from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    json_array,
    validate_table,
)


class PostgresSink(BatchSink):
    _retryable = (DeadlockDetected, SerializationFailure)

    def __init__(
        self,
        connection: Connection | ConnectionPool,
        table: str = "events",
        *,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        parts = validate_table(table, max_parts=2).split(".")
        if any(len(part) > 63 for part in parts):
            raise ValueError("PostgreSQL identifier too long")
        self._connection = connection
        self._insert = sql.SQL("""
            INSERT INTO {} (time, name, body, source, context)
            SELECT * FROM jsonb_to_recordset(%s::jsonb) AS e(
                time timestamptz, name text, body jsonb, source jsonb, context jsonb)
        """).format(sql.Identifier(*parts))
        super().__init__(max_queue_size=max_queue_size, max_buffered_bytes=max_buffered_bytes)

    def _validate(self, row: str) -> str | None:
        if r"\u0000" in row and r"\u0000" in row.replace("\\\\", ""):
            return "NUL in JSON string"
        return None

    def _write(self, rows: list[str]) -> None:
        connection = self._connection
        lease = (
            connection.connection()
            if isinstance(connection, ConnectionPool)
            else nullcontext(connection)
        )
        with lease as db, db.transaction(), db.cursor() as cursor:
            cursor.execute(self._insert, [json_array(rows)])
            if cursor.rowcount != len(rows):
                raise RuntimeError("PostgreSQL did not insert the full batch")
