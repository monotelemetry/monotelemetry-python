"""Write event batches to ScopeDB. Create the table before recording."""

import json
import sys

from ._database import DEFAULT_BUFFER_BYTES, DEFAULT_QUEUE_SIZE, BatchSink, validate_table

if sys.version_info < (3, 11):
    raise ImportError("pyscopedb requires Python 3.11 or newer")
else:
    from pyscopedb import Client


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
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        """Use a pyscopedb client and table name. Queue limits must be positive.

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
        super().__init__(max_queue_size=max_queue_size, max_buffered_bytes=max_buffered_bytes)

    def _write(self, rows: list[str]) -> None:
        self._table.append(json.loads(row, parse_int=_integer) for row in rows)
