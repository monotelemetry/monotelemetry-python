"""Write event batches to ClickHouse."""

from clickhouse_connect.driver.client import Client

from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    schema_sql,
    validate_table,
)


class ClickHouseSink(BatchSink):
    """Queue events for ClickHouse. Close the emitter before closing the client."""

    def __init__(
        self,
        client: Client,
        table: str = "events",
        *,
        auto_create_table: bool = False,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        """Use a clickhouse-connect client and table name. Queue limits must be positive.

        Set auto_create_table=True to create a missing table at setup. Existing
        tables keep their definitions. With the default False, a missing table
        can cause the first write to fail.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.clickhouse import ClickHouseSink
        >>> def record_upload(client):
        ...     sink = ClickHouseSink(client, "events", max_queue_size=1024)
        ...     with mtel.Emitter("uploads", sink=sink) as app:
        ...         app.event("file.uploaded", size_bytes=4096)
        """
        self._client = client
        table = validate_table(table, max_parts=2)
        self._table = ".".join(f"`{part}`" for part in table.split("."))

        def create_table():
            ddl = schema_sql("clickhouse", self._table)
            client.command(ddl.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1))

        super().__init__(
            auto_create_table=auto_create_table,
            create_table=create_table,
            max_queue_size=max_queue_size,
            max_buffered_bytes=max_buffered_bytes,
        )

    def _write(self, rows: list[str]) -> None:
        self._client.raw_insert(
            self._table,
            column_names=("time", "name", "body", "source", "context"),
            insert_block="\n".join(rows),
            fmt="JSONEachRow",
            settings={
                "async_insert": 0,
                "wait_end_of_query": 1,
                "date_time_input_format": "best_effort",
                "date_time_overflow_behavior": "throw",
                "json_type_escape_dots_in_keys": 1,
                "input_format_try_infer_dates": 0,
                "input_format_try_infer_datetimes": 0,
                "input_format_json_try_infer_numbers_from_strings": 0,
                "input_format_json_read_bools_as_numbers": 0,
            },
        )
