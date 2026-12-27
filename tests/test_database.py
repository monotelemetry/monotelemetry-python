from threading import Event

import pytest
from psycopg.errors import DeadlockDetected

from monotelemetry._database import BatchSink
from monotelemetry.postgres import PostgresSink


def record(n=1):
    return {"name": "saved", "body": {"n": n}, "source": {}, "context": {}, "time": "t"}


def test_slow_writer_bounds_bytes_and_releases_capacity(capfd):
    written = []
    started, resume = Event(), Event()

    class Slow(BatchSink):
        def _write(self, rows):
            started.set()
            assert resume.wait(5)
            written.extend(rows)

    sink = Slow(max_buffered_bytes=100)
    try:
        sink(record())
        assert started.wait(5)
        sink(record())
        sink(record("x" * 101))
        resume.set()
        sink.flush()
        sink(record(2))
    finally:
        resume.set()
        sink.close()
    sink(record())
    assert len(written) == 2
    assert '"n":1' in written[0] and '"n":2' in written[1]
    message = capfd.readouterr().err
    assert "queue is full (byte limit)" in message
    assert "oversized event" in message
    assert "sink is closed" in message


@pytest.mark.parametrize("error,calls", [(DeadlockDetected, 3), (TimeoutError, 1)])
def test_only_confirmed_rollbacks_are_retried(error, calls, capfd):
    attempts = []

    class Writer(BatchSink):
        _retryable = PostgresSink._retryable

        def _write(self, rows):
            attempts.append(rows)
            if len(attempts) < 3:
                raise error("private data")

    sink = Writer()
    sink(record())
    sink(record(2))
    sink.close()
    assert len(attempts) == calls
    message = capfd.readouterr().err
    if error is TimeoutError:
        assert "write timed out" in message and "batch size: 2" in message
        assert "private data" not in message
    else:
        assert not message


def test_repeated_write_failure_reports_once_across_batch_sizes(capfd):
    class Offline(BatchSink):
        def _write(self, rows):
            raise ConnectionRefusedError("private data")

    sink = Offline()
    sink(record())
    sink.flush()
    sink(record())
    sink(record(2))
    sink.close()
    message = capfd.readouterr().err
    assert message.count("Offline batch write failed") == 1
    assert "connection refused" in message and "batch size: 1" in message
    assert "private data" not in message
