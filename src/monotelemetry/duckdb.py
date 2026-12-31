"""Write event batches to DuckDB. Create the table before recording."""

from duckdb import CatalogException, DuckDBPyConnection

from ._core import _warn
from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    json_array,
    validate_table,
)


class DuckDBSink(BatchSink):
    """Queue events for DuckDB. Close the emitter before closing the connection."""

    def __init__(
        self,
        connection: DuckDBPyConnection,
        table: str = "events",
        *,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        """Use a DuckDB connection and table name. Queue limits must be positive.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.duckdb import DuckDBSink
        >>> def record_upload(connection):
        ...     sink = DuckDBSink(connection, "events", max_queue_size=1024)
        ...     with mtel.Emitter("uploads", sink=sink) as app:
        ...         app.event("file.uploaded", size_bytes=4096)
        """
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
        try:
            self._connection.execute(self._insert, [json_array(rows)])
        except CatalogException as exc:
            message = str(exc)
            if (
                not message.startswith("Catalog Error: Table with name ")
                or "does not exist" not in message
            ):
                raise
            _warn("DuckDBSink batch write failed (table does not exist)", len(rows))
