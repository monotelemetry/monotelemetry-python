from contextlib import nullcontext

from psycopg import Connection, sql
from psycopg_pool import ConnectionPool

from ._database import BatchSink, json_array, validate_table


class PostgresSink(BatchSink):
    def __init__(
        self,
        connection: Connection | ConnectionPool,
        table: str = "events",
        *,
        max_queue_size: int = 2048,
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
        super().__init__(max_queue_size=max_queue_size)

    def _accepts(self, row: str) -> bool:
        return r"\u0000" not in row or r"\u0000" not in row.replace("\\\\", "")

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
