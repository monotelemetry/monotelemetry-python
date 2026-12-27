import json
import os
import sys
import threading
from typing import Any

from ._core import Event, _warn
from .logging import _LogBody

_lock = threading.Lock()
_colors = {"ERROR": 31, "WARN": 33, "INFO": 32, "DEBUG": 35, "TRACE": 90, "CRITICAL": 31}


def _label(value: str) -> str:
    return json.dumps(str(value), ensure_ascii=False)[1:-1]


def _field(key: str, value: Any) -> str:
    try:
        text = json.dumps(
            value, ensure_ascii=False, default=str, allow_nan=False, separators=(",", ":")
        )
    except (ValueError, TypeError, RecursionError):
        _warn("TerminalSink could not serialize a field, using null")
        text = "null"
    return f"{_label(key)}={text}"


class TerminalSink:
    def __init__(self, *, color: bool | None = None, show_source: bool = False):
        if color is None:
            color = "NO_COLOR" not in os.environ and bool(sys.stderr and sys.stderr.isatty())
        self.color = color
        self.show_source = show_source

    def __call__(self, record: Event) -> None:
        body = record["body"]
        label = "EVENT"
        if isinstance(body, _LogBody):
            level = body.overrides.get("levelname", body.get("levelname"))
            if level:
                label = "WARN" if level == "WARNING" else _label(level)
        tag = f"{label:5}"
        if self.color:
            tag = f"\x1b[{_colors.get(label, 36)}m{tag}\x1b[0m"
        parts = [record["time"], tag, _label(record["name"])]
        for key, value in body.items():
            if (
                isinstance(body, _LogBody)
                and key in ("levelname", "levelno")
                and key in body.generated
            ):
                continue
            parts.append(_field(key, value))
        for key, value in record["source"].items():
            if self.show_source or key in ("component", "code_location"):
                parts.append(_field(key, value))
        for key, value in record["context"].items():
            parts.append(_field(key, value))
        line = " ".join(parts) + "\n"
        with _lock:
            sys.stderr.write(line)
