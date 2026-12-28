import atexit
import json
import re
from collections import deque
from contextlib import suppress
from threading import Condition, Thread
from time import sleep

from ._core import Event, _delivering, _Isolate, _warn

_BATCH_SIZE = 256
DEFAULT_QUEUE_SIZE = 8192
DEFAULT_BUFFER_BYTES = 16 * 1024 * 1024


def validate_table(table: str, max_parts: int = 3) -> str:
    parts = table.split(".")
    if len(parts) > max_parts or not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) for p in parts):
        raise ValueError("Invalid table name")
    return table


def json_array(rows: list[str]) -> str:
    return "[" + ",".join(rows) + "]"


class BatchSink:
    _retryable: tuple[type[Exception], ...] = ()

    def __init__(
        self,
        *,
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        if type(max_queue_size) is not int or max_queue_size < 1:
            raise ValueError("max_queue_size must be positive")
        if type(max_buffered_bytes) is not int or max_buffered_bytes < 1:
            raise ValueError("max_buffered_bytes must be positive")
        self._max_buffered_bytes = max_buffered_bytes
        self._condition = Condition()
        self._pending: deque[str] = deque(maxlen=max_queue_size)
        self._batch_size = min(max_queue_size, _BATCH_SIZE)
        self._buffered = 0
        self._submitted = 0
        self._finished = 0
        self._flush_to = 0
        self._closed = False
        self._worker = Thread(target=self._run, name=type(self).__name__, daemon=True)
        self._worker.start()
        atexit.register(self._stop)

    def _validate(self, row: str) -> str | None:
        return None

    def __call__(self, event: Event) -> None:
        """Queue one record. A full queue drops the incoming record and reports the failure on stderr.

        >>> import monotelemetry as mtel
        >>> record = mtel.Event(time="2026-01-01T00:00:00Z", name="file.uploaded",
        ...                     body={}, source={}, context={})
        >>> import duckdb
        >>> from monotelemetry.duckdb import DuckDBSink
        >>> db = duckdb.connect()
        >>> sink = DuckDBSink(db)
        >>> _ = db.execute(
        ...     "CREATE TABLE events(time TIMESTAMP, name VARCHAR,"
        ...     " body JSON, source JSON, context JSON)"
        ... )
        >>> sink(record)
        >>> sink.close()
        >>> db.execute("SELECT name FROM events").fetchone()
        ('file.uploaded',)
        >>> db.close()
        """
        row = None
        with suppress(Exception):
            canonical = {
                "time": event["time"],
                "name": event["name"],
                "body": event["body"],
                "source": event["source"],
                "context": event["context"],
            }
            row = json.dumps(canonical, default=str, allow_nan=False, separators=(",", ":"))
        if row is None:
            _warn(f"{type(self).__name__} dropped an event because JSON encoding failed")
            return
        size = len(row) + 1
        if size > self._max_buffered_bytes:
            _warn(f"{type(self).__name__} dropped an oversized event (byte limit)")
            return
        reason = self._validate(row)
        if reason:
            _warn(f"{type(self).__name__} dropped an invalid event ({reason})")
            return
        with self._condition:
            if self._closed:
                reason = "the sink is closed"
            elif len(self._pending) == self._pending.maxlen:
                reason = "the queue is full (row limit)"
            elif self._buffered + size > self._max_buffered_bytes:
                reason = "the queue is full (byte limit)"
            else:
                self._pending.append(row)
                self._buffered += size
                self._submitted += 1
                if len(self._pending) in (1, self._batch_size):
                    self._condition.notify_all()
                return
        _warn(f"{type(self).__name__} dropped an event because {reason}")

    def _write(self, rows: list[str]) -> None:
        raise NotImplementedError

    def _run(self) -> None:
        _delivering.set(True)
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._pending or self._closed)
                if not self._pending:
                    return
                self._condition.wait_for(
                    lambda: (
                        self._closed
                        or self._flush_to > self._finished
                        or len(self._pending) >= self._batch_size
                    ),
                    timeout=0.2,
                )
                count = min(self._batch_size, len(self._pending))
                rows = [self._pending.popleft() for _ in range(count)]
            size = sum(len(row) + 1 for row in rows)
            with _Isolate(self, "batch write failed", batch_size=count):
                for delay in (0.05, 0.2, None):
                    try:
                        self._write(rows)
                        break
                    except self._retryable:
                        if delay is None:
                            raise
                        sleep(delay)
            del rows
            with self._condition:
                self._buffered -= size
                self._finished += count
                self._condition.notify_all()

    def flush(self, timeout_millis: int = 30000) -> None:
        """Wait for queued writes up to timeout_millis, leaving the sink open.

        >>> import duckdb
        >>> from monotelemetry.duckdb import DuckDBSink
        >>> db = duckdb.connect()
        >>> sink = DuckDBSink(db)
        >>> sink.flush(timeout_millis=5000)
        >>> sink.close()
        >>> db.close()
        """
        with self._condition:
            target = self._flush_to = self._submitted
            self._condition.notify_all()
            finished = self._condition.wait_for(
                lambda: self._finished >= target, timeout=timeout_millis / 1000
            )
        if not finished:
            _warn(f"{type(self).__name__} timed out waiting for pending writes")

    def _stop(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()
        self._worker.join(timeout=30)
        if self._worker.is_alive():
            _warn(f"{type(self).__name__} timed out waiting for pending writes")

    def close(self) -> None:
        """Stop accepting events and wait up to 30 seconds for pending writes. Close the client separately.

        >>> import duckdb
        >>> from monotelemetry.duckdb import DuckDBSink
        >>> db = duckdb.connect()
        >>> sink = DuckDBSink(db)
        >>> sink.close()
        >>> db.close()
        """
        self._stop()
        atexit.unregister(self._stop)
