from duckdb import DuckDBPyConnection

from ._database import BatchSink, json_array, validate_table


class DuckDBSink(BatchSink):
    def __init__(self, connection: DuckDBPyConnection, table: str = "events"):
        target = ".".join(f'"{part}"' for part in validate_table(table).split("."))
        self._connection = connection
        self._insert = f"""
            INSERT INTO {target} (time, name, source, context, body)
            SELECT value ->> 'time', value ->> 'name',
                   value -> 'source', value -> 'context', value -> 'body'
            FROM json_each(?)
        """
        super().__init__()

    def _write(self, rows: list[str]) -> None:
        self._connection.execute(self._insert, [json_array(rows)])
