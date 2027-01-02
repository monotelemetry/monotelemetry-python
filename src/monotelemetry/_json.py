import json
import math
import sys
from threading import Lock
from typing import Any, TextIO

from ._core import Event, _Isolate, _warn


def _finite(value: Any, active: set[int]) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if not isinstance(value, (dict, list, tuple)):
        return value
    key = id(value)
    if key in active:
        raise ValueError("Circular reference detected")
    active.add(key)
    if isinstance(value, dict):
        result = {name: _finite(item, active) for name, item in value.items()}
    else:
        result = [_finite(item, active) for item in value]
    active.remove(key)
    return result


def _dumps(value: Any, *, ensure_ascii: bool = True) -> str:
    return json.dumps(
        _finite(value, set()),
        ensure_ascii=ensure_ascii,
        default=str,
        allow_nan=False,
        separators=(",", ":"),
    )


def _encode_event(event: Event, sink: object) -> str | None:
    with _Isolate(sink, "dropped an event because JSON encoding failed"):
        record = {
            "time": event["time"],
            "name": event["name"],
            "body": event["body"],
            "source": event["source"],
            "context": event["context"],
        }
        try:
            return _dumps(record)
        except Exception as error:
            if isinstance(error, RecursionError):
                raise
            for group in ("body", "source"):
                fields = {}
                for key, value in record[group].items():
                    fields[key] = None
                    with _Isolate(sink, "field JSON encoding failed"):
                        fields[key] = json.loads(_dumps(value))
                record[group] = fields
            return _dumps(record)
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
