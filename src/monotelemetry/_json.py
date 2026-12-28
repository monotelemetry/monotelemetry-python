import json
import sys
from threading import Lock
from typing import TextIO

from ._core import Event, _Isolate, _warn


def _encode_event(event: Event, sink: object) -> str | None:
    with _Isolate(sink, "dropped an event because JSON encoding failed"):
        record = {
            "time": event["time"],
            "name": event["name"],
            "body": event["body"],
            "source": event["source"],
            "context": event["context"],
        }
        return json.dumps(record, default=str, allow_nan=False, separators=(",", ":"))
    return None


class JSONSink:
    """Write one complete event per line as JSON to a text stream."""

    def __init__(self, stream: TextIO | None = None):
        """Flush each line on standard output by default. A supplied stream keeps its buffering.

        >>> import monotelemetry as mtel
        >>> sink = mtel.JSONSink()
        """
        self._stream = sys.stdout if stream is None else stream
        self._flush_lines = stream is None
        if not callable(getattr(self._stream, "write", None)) or not callable(
            getattr(self._stream, "flush", None)
        ):
            raise TypeError("Expected a writable text stream")
        self._lock = Lock()

    def __call__(self, record: Event) -> None:
        """Write a single JSON line synchronously.

        >>> import json
        >>> from io import StringIO
        >>> import monotelemetry as mtel
        >>> output = StringIO()
        >>> record = mtel.Event(time="2026-01-01T00:00:00Z", name="file.uploaded",
        ...                     body={}, source={}, context={"file_id": "F42"})
        >>> mtel.JSONSink(output)(record)
        >>> json.loads(output.getvalue()) == record
        True
        """
        row = _encode_event(record, self)
        if row is None:
            return
        line = row + "\n"
        with _Isolate(self, "write failed"), self._lock:
            if self._stream.write(line) != len(line):
                _warn("JSONSink write failed (short write)")
            elif self._flush_lines:
                self._stream.flush()

    def flush(self) -> None:
        """Flush the stream without closing it. Emitter shutdown also calls this method.

        >>> from io import StringIO
        >>> import monotelemetry as mtel
        >>> output = StringIO()
        >>> mtel.JSONSink(output).flush()
        >>> output.closed
        False
        """
        with _Isolate(self, "flush failed"), self._lock:
            self._stream.flush()
