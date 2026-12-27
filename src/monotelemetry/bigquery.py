import json
import re

from google.api_core.retry import Retry
from google.cloud.bigquery import Client

from ._database import DEFAULT_BUFFER_BYTES, DEFAULT_QUEUE_SIZE, BatchSink

_NO_RETRY = Retry(predicate=lambda _: False)


class BigQuerySink(BatchSink):
    def __init__(
        self,
        client: Client,
        table: str,
        *,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        if not re.fullmatch(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", table):
            raise ValueError("Expected project.dataset.table")
        self._client = client
        self._table = table
        super().__init__(max_queue_size=max_queue_size, max_buffered_bytes=max_buffered_bytes)

    def _write(self, rows: list[str]) -> None:
        batch = []
        size = 0
        for data in rows:
            parsed = json.loads(data)
            row = {
                "time": re.sub(r"(\.\d{6})\d+", r"\1", parsed["time"]),
                "name": parsed["name"],
                "body": json.dumps(parsed["body"], separators=(",", ":")),
                "source": json.dumps(parsed["source"], separators=(",", ":")),
                "context": json.dumps(parsed["context"], separators=(",", ":")),
            }
            length = len(json.dumps(row)) + 128
            if length > 9_500_000:
                raise ValueError("BigQuery row too large")
            if size + length > 9_500_000:
                self._insert(batch)
                batch = []
                size = 0
            batch.append(row)
            size += length
        self._insert(batch)

    def _insert(self, batch: list[dict]) -> None:
        errors = self._client.insert_rows_json(self._table, batch, retry=_NO_RETRY, timeout=15)
        if errors:
            raise RuntimeError(f"BigQuery reported {len(errors)} row errors")
