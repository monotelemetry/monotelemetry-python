from duckdb import DuckDBPyConnection

from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    json_array,
    validate_table,
)


class DuckDBSink(BatchSink):
    def __init__(
        self,
        connection: DuckDBPyConnection,
        table: str = "events",
        *,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        target = ".".join(f'"{part}"' for part in validate_table(table).split("."))
        self._connection = connection
        self._insert = f"""
            INSERT INTO {target} (time, name, body, source, context)
            SELECT value ->> 'time', value ->> 'name',
                   value -> 'body', value -> 'source', value -> 'context'
            FROM json_each(?)
        """
        super().__init__(max_queue_size=max_queue_size, max_buffered_bytes=max_buffered_bytes)

    def _write(self, rows: list[str]) -> None:
        self._connection.execute(self._insert, [json_array(rows)])
