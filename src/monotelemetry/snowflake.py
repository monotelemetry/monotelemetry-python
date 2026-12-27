from snowflake.connector import SnowflakeConnection

from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    json_array,
    validate_table,
)

_INSERT = """
    INSERT INTO IDENTIFIER(?) (time, name, body, source, context)
    SELECT TO_TIMESTAMP_NTZ(value:time::STRING, 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'),
           value:name::STRING, value:body, value:source, value:context
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))
"""


class SnowflakeSink(BatchSink):
    def __init__(
        self,
        connection: SnowflakeConnection,
        table: str = "events",
        *,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        self._connection = connection
        self._table = validate_table(table)
        super().__init__(max_queue_size=max_queue_size, max_buffered_bytes=max_buffered_bytes)

    def _write(self, rows: list[str]) -> None:
        with self._connection.cursor() as cursor:
            cursor.execute(_INSERT, (self._table, json_array(rows)), _force_qmark_paramstyle=True)
            if cursor.rowcount not in (None, -1, len(rows)):
                raise RuntimeError("Unexpected Snowflake insert count")
