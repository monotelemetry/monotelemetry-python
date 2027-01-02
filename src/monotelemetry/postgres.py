"""Write event batches to PostgreSQL."""

from contextlib import nullcontext
from time import sleep

from psycopg import Connection, sql
from psycopg.errors import (
    DeadlockDetected,
    DuplicateTable,
    SerializationFailure,
    UndefinedTable,
    UniqueViolation,
)
from psycopg.rows import tuple_row
from psycopg_pool import ConnectionPool

from ._core import _warn
from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    json_array,
    schema_sql,
    validate_table,
)


class PostgresSink(BatchSink):
    """Queue events for PostgreSQL. Close the emitter before closing the connection."""

    def __init__(
        self,
        connection: Connection | ConnectionPool,
        table: str = "events",
        *,
        auto_create_table: bool = False,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        """Use a psycopg connection or pool and table name. Queue limits must be positive.

        Set auto_create_table=True to create a missing table at setup. Existing
        tables keep their definitions. With the default False, a missing table
        can cause the first write to fail.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.postgres import PostgresSink
        >>> def record_upload(connection):
        ...     sink = PostgresSink(connection, "events", max_queue_size=1024)
        ...     with mtel.Emitter("uploads", sink=sink) as app:
        ...         app.event("file.uploaded", size_bytes=4096)
        """
        parts = validate_table(table, max_parts=2).split(".")
        if any(len(part) > 63 for part in parts):
            raise ValueError("PostgreSQL identifier too long")
        self._connection = connection
        self._insert = sql.SQL("""
            INSERT INTO {} (time, name, body, source, context)
            SELECT * FROM jsonb_to_recordset(%s::jsonb) AS e(
                time timestamptz, name text, body jsonb, source jsonb, context jsonb)
        """).format(sql.Identifier(*parts))

        def create_table():
            lease = (
                connection.connection()
                if isinstance(connection, ConnectionPool)
                else nullcontext(connection)
            )
            with lease as db:
                target = sql.Identifier(*parts).as_string(db)
                probe = "SELECT to_regclass(%s) IS NOT NULL"
                with db.transaction(), db.cursor(row_factory=tuple_row) as cursor:
                    if cursor.execute(probe, (target,)).fetchone()[0]:
                        return
                    try:
                        with db.transaction():
                            cursor.execute(schema_sql("postgres", target))
                    except (DuplicateTable, UniqueViolation):
                        if not cursor.execute(probe, (target,)).fetchone()[0]:
                            raise

        super().__init__(
            auto_create_table=auto_create_table,
            create_table=create_table,
            max_queue_size=max_queue_size,
            max_buffered_bytes=max_buffered_bytes,
        )

    def _validate(self, row: str) -> str | None:
        if r"\u0000" in row and r"\u0000" in row.replace("\\\\", ""):
            return "NUL in JSON string"
        return None

    def _write(self, rows: list[str]) -> None:
        connection = self._connection
        data = json_array(rows)
        for delay in (0.05, 0.2, None):
            try:
                lease = (
                    connection.connection()
                    if isinstance(connection, ConnectionPool)
                    else nullcontext(connection)
                )
                with lease as db, db.transaction(), db.cursor() as cursor:
                    cursor.execute(self._insert, [data])
                    if cursor.rowcount != len(rows):
                        raise RuntimeError("PostgreSQL did not insert the full batch")
                return
            except UndefinedTable:
                _warn("PostgresSink batch write failed (table does not exist)", len(rows))
                return
            except (DeadlockDetected, SerializationFailure) as exc:
                if delay is None:
                    reason = (
                        "deadlock after retries, SQLSTATE 40P01"
                        if isinstance(exc, DeadlockDetected)
                        else "serialization failure after retries, SQLSTATE 40001"
                    )
                    _warn(f"PostgresSink batch write failed ({reason})", len(rows))
                    return
                sleep(delay)
