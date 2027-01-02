"""Write event batches to DuckDB."""

from time import sleep

from duckdb import CatalogException, DuckDBPyConnection, TransactionException

from ._core import _warn
from ._database import (
    DEFAULT_BUFFER_BYTES,
    DEFAULT_QUEUE_SIZE,
    BatchSink,
    json_array,
    schema_sql,
    validate_table,
)


class DuckDBSink(BatchSink):
    """Queue events for DuckDB. Close the emitter before closing the connection."""

    def __init__(
        self,
        connection: DuckDBPyConnection,
        table: str = "events",
        *,
        auto_create_table: bool = False,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        """Use a DuckDB connection and table name. Queue limits must be positive.

        Set auto_create_table=True to create a missing table at setup. Existing
        tables keep their definitions. With the default False, a missing table
        can cause the first write to fail. For new files, set DuckDB's
        storage_compatibility_version to v1.5.0 or later for VARIANT columns.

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

        def create_table():
            probe = f"SELECT * FROM {target} LIMIT 0"
            try:
                connection.execute(probe)
                return
            except CatalogException:
                pass
            ddl = schema_sql("duckdb", target)
            connection.begin()
            try:
                connection.execute(ddl)
            except BaseException as exc:
                connection.rollback()
                if not (
                    isinstance(exc, CatalogException)
                    and "already exists" in str(exc)
                    or isinstance(exc, TransactionException)
                    and "Catalog write-write conflict" in str(exc)
                ):
                    raise
                for delay in (0, 0.005, 0.01, 0.02, 0.04, 0.08, 0.16):
                    sleep(delay)
                    try:
                        connection.execute(probe)
                        return
                    except CatalogException:
                        pass
                raise
            connection.commit()

        super().__init__(
            auto_create_table=auto_create_table,
            create_table=create_table,
            max_queue_size=max_queue_size,
            max_buffered_bytes=max_buffered_bytes,
        )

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
