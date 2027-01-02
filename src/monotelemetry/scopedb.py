"""Write event batches to ScopeDB."""

import json
from importlib.resources import files

from pyscopedb import APIError, Client

from ._database import DEFAULT_BUFFER_BYTES, DEFAULT_QUEUE_SIZE, BatchSink, validate_table


def _integer(value: str) -> int | str:
    number = int(value)
    return number if -(2**63) <= number < 2**63 else value


class ScopeDBSink(BatchSink):
    """Queue events for ScopeDB. Close the emitter before closing the client."""

    def __init__(
        self,
        client: Client,
        table: str = "events",
        *,
        auto_create_table: bool = False,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        """Use a pyscopedb client and table name. Queue limits must be positive.

        Set auto_create_table=True to create a missing table at setup. Existing
        tables keep their definitions. With the default False, a missing table
        can cause the first write to fail.

        >>> import monotelemetry as mtel
        >>> from monotelemetry.scopedb import ScopeDBSink
        >>> def record_upload(client):
        ...     sink = ScopeDBSink(client, "events", max_queue_size=1024)
        ...     with mtel.Emitter("uploads", sink=sink) as app:
        ...         app.event("file.uploaded", size_bytes=4096)
        """
        *prefix, name = validate_table(table).split(".")
        self._table = client.table(
            name,
            database=prefix[0] if len(prefix) == 2 else "scopedb",
            schema=prefix[-1] if prefix else "public",
        )

        def create_table():
            catalog = self._table.catalog()
            definition = json.loads(
                files("monotelemetry").joinpath("schemas/scopedb/catalog.json").read_bytes()
            )
            definition["name"] = name
            for attempt in range(4):
                try:
                    catalog.get()
                    return
                except APIError as exc:
                    if exc.http_status != 404 or exc.code != "not_found":
                        raise
                if attempt == 3:
                    raise RuntimeError("ScopeDB catalog changed during table creation")
                plan = catalog.apply(definition, dry_run=True)
                if plan.before is not None:
                    return
                if plan.destructive or plan.after is None or plan.after.get("name") != name:
                    raise RuntimeError("unexpected ScopeDB table creation plan")
                try:
                    catalog.apply(definition, expected_version=plan.version)
                    return
                except APIError as exc:
                    if (
                        exc.http_status != 412
                        or exc.code != "precondition_failed"
                        or exc.outcome != "rejected"
                    ):
                        raise

        super().__init__(
            auto_create_table=auto_create_table,
            create_table=create_table,
            max_queue_size=max_queue_size,
            max_buffered_bytes=max_buffered_bytes,
        )

    def _write(self, rows: list[str]) -> None:
        self._table.append(json.loads(row, parse_int=_integer) for row in rows)
