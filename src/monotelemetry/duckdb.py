from duckdb import DuckDBPyConnection

from ._database import BatchSink, json_array, validate_table


class DuckDBSink(BatchSink):
    def __init__(
        self, connection: DuckDBPyConnection, table: str = "events", *, max_queue_size: int = 2048
    ):
        target = ".".join(f'"{part}"' for part in validate_table(table).split("."))
        self._connection = connection
        self._insert = f"""
            INSERT INTO {target} (time, name, body, source, context)
            SELECT value ->> 'time', value ->> 'name',
                   value -> 'body', value -> 'source', value -> 'context'
            FROM json_each(?)
        """
        super().__init__(max_queue_size=max_queue_size)

    def _write(self, rows: list[str]) -> None:
        self._connection.execute(self._insert, [json_array(rows)])
