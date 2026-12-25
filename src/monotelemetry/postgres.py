from psycopg import Connection

from ._database import BatchSink, json_array, validate_table


class PostgresSink(BatchSink):
    def __init__(self, connection: Connection, table: str = "events"):
        parts = validate_table(table, max_parts=2).split(".")
        if any(len(part) > 63 for part in parts):
            raise ValueError("PostgreSQL identifier too long")
        target = ".".join(f'"{part}"' for part in parts)
        self._connection = connection
        self._insert = f"""
            INSERT INTO {target} (time, name, body, source, context)
            SELECT * FROM jsonb_to_recordset(%s::jsonb) AS e(
                time timestamptz, name text, body jsonb, source jsonb, context jsonb)
        """
        super().__init__()

    def _write(self, rows: list[str]) -> None:
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(self._insert, [json_array(rows)])
            if cursor.rowcount != len(rows):
                raise RuntimeError("PostgreSQL did not insert the full batch")
