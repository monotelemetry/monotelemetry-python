import atexit
import json
import re
from collections import Counter, deque
from contextlib import AbstractContextManager, suppress
from threading import Condition, Thread

from ._core import Event, _Attempt, _delivering

_BATCH_SIZE = 256
_BUFFER_BYTES = 8 * 1024 * 1024


def validate_table(table: str, max_parts: int = 3) -> str:
    parts = table.split(".")
    if len(parts) > max_parts or not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) for p in parts):
        raise ValueError("Invalid table name")
    return table


def json_array(rows: list[str]) -> str:
    return "[" + ",".join(rows) + "]"


class BatchSink(AbstractContextManager):
    def __init__(self, *, max_queue_size: int):
        if max_queue_size < 1:
            raise ValueError("max_queue_size must be positive")
        self._condition = Condition()
        self._pending: deque[str] = deque(maxlen=max_queue_size)
        self._batch_size = min(max_queue_size, _BATCH_SIZE)
        self._buffered = 0
        self._submitted = 0
        self._finished = 0
        self._flush_to = 0
        self._failures: Counter[str] = Counter()
        self._closed = False
        self._worker = Thread(target=self._run, name=type(self).__name__, daemon=True)
        self._worker.start()
        atexit.register(self._stop)

    def _accepts(self, row: str) -> bool:
        return True

    def __call__(self, event: Event) -> None:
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
        if row is not None and (len(row) + 1 > _BUFFER_BYTES or not self._accepts(row)):
            row = None
        with self._condition:
            if self._closed:
                return
            if row is None:
                self._failures["invalid or oversized"] += 1
                return
            if (
                len(self._pending) == self._pending.maxlen
                or self._buffered + len(row) + 1 > _BUFFER_BYTES
            ):
                self._failures["dropped because the queue was full"] += 1
                return
            self._pending.append(row)
            self._buffered += len(row) + 1
            self._submitted += 1
            if len(self._pending) in (1, self._batch_size):
                self._condition.notify_all()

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
                self._buffered -= sum(len(row) + 1 for row in rows)
            with _Attempt() as attempt:
                self._write(rows)
            del rows
            with self._condition:
                if attempt.error is not None:
                    self._failures[f"unconfirmed ({attempt.error.__name__})"] += count
                self._finished += count
                self._condition.notify_all()

    def flush(self, timeout_millis: int = 30000) -> None:
        with self._condition:
            target = self._flush_to = self._submitted
            self._condition.notify_all()
            if not self._condition.wait_for(
                lambda: self._finished >= target, timeout=timeout_millis / 1000
            ):
                raise TimeoutError(f"Timed out waiting for {type(self).__name__} to flush")
            self._report()

    def _stop(self) -> None:
        with self._condition:
            self._closed = True
            self._condition.notify_all()
        self._worker.join()

    def close(self) -> None:
        self._stop()
        atexit.unregister(self._stop)
        with self._condition:
            self._report()

    def _report(self) -> None:
        if self._failures:
            details = ", ".join(f"{count} {reason}" for reason, count in self._failures.items())
            self._failures.clear()
            raise OSError(f"{type(self).__name__}: {details}")

    def __exit__(self, exc_type, exc, traceback) -> None:
        if exc_type is None:
            self.close()
        else:
            with suppress(OSError):
                self.close()
