import atexit
import re
from collections import deque
from collections.abc import Callable
from importlib.resources import files
from threading import Condition, Thread, current_thread

from ._core import Event, _delivering, _Isolate, _warn
from ._json import _encode_event

_BATCH_SIZE = 256
_SLOW_WRITE_SECONDS = 30
DEFAULT_QUEUE_SIZE = 8192
DEFAULT_BUFFER_BYTES = 16 * 1024 * 1024


def validate_table(table: str, max_parts: int = 3) -> str:
    parts = table.split(".")
    if len(parts) > max_parts or not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) for p in parts):
        raise ValueError("Invalid table name")
    return table


def schema_sql(database: str, target: str) -> str:
    path = files("monotelemetry").joinpath(f"schemas/{database}/schema.sql")
    return path.read_text(encoding="utf-8").replace("events", target)


def json_array(rows: list[str]) -> str:
    return "[" + ",".join(rows) + "]"


class BatchSink:
    def __init__(
        self,
        *,
        auto_create_table: bool,
        create_table: Callable[[], None],
        max_queue_size: int = DEFAULT_QUEUE_SIZE,
        max_buffered_bytes: int = DEFAULT_BUFFER_BYTES,
    ):
        if type(max_queue_size) is not int or max_queue_size < 1:
            raise ValueError("max_queue_size must be positive")
        if type(max_buffered_bytes) is not int or max_buffered_bytes < 1:
            raise ValueError("max_buffered_bytes must be positive")
        if type(auto_create_table) is not bool:
            raise TypeError("auto_create_table must be a boolean")
        if auto_create_table:
            token = _delivering.set(True)
            try:
                create_table()
            finally:
                _delivering.reset(token)
        self._max_buffered_bytes = max_buffered_bytes
        self._condition = Condition()
        self._pending: deque[str] = deque()
        self._max_queue_size = max_queue_size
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
        >>> def enqueue(sink, record: mtel.Event):
        ...     sink(record)
        """
        row = _encode_event(event, self)
        if row is None:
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
            elif self._submitted - self._finished >= self._max_queue_size:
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
        try:
            self._write_batches()
        finally:
            with self._condition:
                self._closed = True
                self._pending.clear()
                self._buffered = 0
                self._finished = self._submitted
                self._condition.notify_all()

    def _write_batches(self) -> None:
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
                self._write(rows)
            del rows
            with self._condition:
                self._buffered -= size
                self._finished += count
                self._condition.notify_all()

    def flush(self, timeout_millis: int | None = None) -> None:
        """Wait for writes queued before this call, leaving the sink open.

        By default, warn after 30 seconds and keep waiting. An explicit timeout
        stops the wait and reports a warning without cancelling writes.

        >>> def checkpoint(sink):
        ...     sink.flush(timeout_millis=5000)
        """
        if current_thread() is self._worker:
            _warn(f"{type(self).__name__} cannot flush from its own worker")
            return
        with self._condition:
            target = self._flush_to = self._submitted
            self._condition.notify_all()
            timeout = _SLOW_WRITE_SECONDS if timeout_millis is None else timeout_millis / 1000
            if self._condition.wait_for(lambda: self._finished >= target, timeout=timeout):
                return
        if timeout_millis is not None:
            _warn(f"{type(self).__name__} timed out waiting for pending writes")
            return
        _warn(f"{type(self).__name__} still waiting for pending writes after 30 seconds")
        with self._condition:
            self._condition.wait_for(lambda: self._finished >= target)

    def _stop(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()
        if current_thread() is self._worker:
            return
        self._worker.join(timeout=_SLOW_WRITE_SECONDS)
        if self._worker.is_alive():
            _warn(f"{type(self).__name__} still waiting for pending writes after 30 seconds")
            self._worker.join()

    def close(self) -> None:
        """Stop accepting events and wait for the writer to finish. Close the client separately.

        If the wait reaches 30 seconds, the sink warns and keeps waiting.

        >>> def finish(sink):
        ...     sink.close()
        """
        self._stop()
        atexit.unregister(self._stop)
