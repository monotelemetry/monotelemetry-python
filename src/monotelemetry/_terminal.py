import json
import os
import sys
import threading
from datetime import UTC, datetime
from typing import Any

from ._core import Event, _warn

_lock = threading.Lock()


def _label(value: str) -> str:
    return json.dumps(str(value), ensure_ascii=False)[1:-1]


def _field(key: str, value: Any, color: bool) -> str:
    try:
        text = json.dumps(
            value, ensure_ascii=False, default=str, allow_nan=False, separators=(",", ":")
        )
    except (ValueError, TypeError, RecursionError):
        _warn("TerminalSink could not serialize a field, using null")
        text = "null"
    label = _label(key) + "="
    if color:
        label = f"\x1b[2m{label}\x1b[0m"
    return label + text


class TerminalSink:
    """Print UTC time, event name, body and context.* fields to standard error."""

    def __init__(self, *, color: bool | None = None, show_source: bool = False):
        """Enable show_source to include source.* fields. Color follows the terminal and NO_COLOR.

        >>> import monotelemetry as mtel
        >>> sink = mtel.TerminalSink(show_source=True, color=False)
        """
        if color is None:
            color = "NO_COLOR" not in os.environ and bool(sys.stderr and sys.stderr.isatty())
        self.color = color
        self.show_source = show_source

    def __call__(self, record: Event) -> None:
        """Write a formatted record to standard error.

        >>> import monotelemetry as mtel
        >>> record = mtel.Event(time="2026-01-01T00:00:00Z", name="file.uploaded",
        ...                     body={}, source={}, context={})
        >>> from contextlib import redirect_stderr
        >>> from io import StringIO
        >>> with redirect_stderr(StringIO()) as output:
        ...     mtel.TerminalSink(color=False)(record)
        >>> "file.uploaded" in output.getvalue()
        True
        """
        timestamp = datetime.fromisoformat(record["time"]).astimezone(UTC)
        time = timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        name = _label(record["name"])
        if self.color:
            time = f"\x1b[2m{time}\x1b[0m"
            name = f"\x1b[1;32m{name}\x1b[0m"
        parts = [time, name]
        for key, value in record["body"].items():
            parts.append(_field(key, value, self.color))
        if self.show_source:
            for key, value in record["source"].items():
                parts.append(_field(f"source.{key}", value, self.color))
        for key, value in record["context"].items():
            parts.append(_field(f"context.{key}", value, self.color))
        line = " ".join(parts) + "\n"
        with _lock:
            sys.stderr.write(line)
