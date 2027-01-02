"""Write event batches to Snowflake."""

from snowflake.connector import SnowflakeConnection

from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    json_array,
    schema_sql,
    validate_table,
)

_INSERT = """
    INSERT INTO IDENTIFIER(?) (time, name, body, source, context)
    SELECT TO_TIMESTAMP_NTZ(value:time::STRING, 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'),
           value:name::STRING, value:body, value:source, value:context
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))
"""


class SnowflakeSink(BatchSink):
    """Queue events for Snowflake. Close the emitter before closing the connection."""

    def __init__(
        self,
        connection: SnowflakeConnection,
        table: str = "events",
        *,
        auto_create_table: bool = False,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        """Use a Snowflake connector connection and table name. Queue limits must be positive.

        Set auto_create_table=True to create a missing table at setup. Existing
        tables keep their definitions. With the default False, a missing table
        can cause the first write to fail.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.snowflake import SnowflakeSink
        >>> def record_upload(connection):
        ...     sink = SnowflakeSink(connection, "events", max_queue_size=1024)
        ...     with mtel.Emitter("uploads", sink=sink) as app:
        ...         app.event("file.uploaded", size_bytes=4096)
        """
        self._connection = connection
        self._table = validate_table(table)

        def create_table():
            ddl = schema_sql("snowflake", "IDENTIFIER(?)")
            with connection.cursor() as cursor:
                cursor.execute(
                    ddl.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1),
                    (table,),
                    _force_qmark_paramstyle=True,
                )

        super().__init__(
            auto_create_table=auto_create_table,
            create_table=create_table,
            max_queue_size=max_queue_size,
            max_buffered_bytes=max_buffered_bytes,
        )

    def _write(self, rows: list[str]) -> None:
        with self._connection.cursor() as cursor:
            cursor.execute(_INSERT, (self._table, json_array(rows)), _force_qmark_paramstyle=True)
            if cursor.rowcount not in (None, -1, len(rows)):
                raise RuntimeError("Unexpected Snowflake insert count")
