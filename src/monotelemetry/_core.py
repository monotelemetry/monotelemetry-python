import json
import logging
import os
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from time import time_ns
from typing import Any, TypedDict

try:
    from opentelemetry.trace import get_current_span
except ImportError:
    get_current_span = None


class Event(TypedDict):
    time: str
    name: str
    source: dict[str, str]
    context: dict[str, str]
    body: dict[str, Any]


class _Source(dict[str, str]):
    observed_ns: int
    trace: tuple[int, int, int] | None = None
    resource: tuple[str, dict] | None = None
    scope: tuple[str, str, str, dict] | None = None
    span_event: bool | None = None
    dropped_attributes = 0


def _current_span():
    return get_current_span().get_span_context() if get_current_span else None


_fields: ContextVar[dict[str, str]] = ContextVar("monotelemetry.context")
_delivering = ContextVar("monotelemetry.delivering", default=False)
_config: tuple[dict[str, str], Callable[[Event], None]] | None = None
_stdout_lock = threading.Lock()


def _stdout(record: Event) -> None:
    line = json.dumps(
        record, default=str, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    )
    with _stdout_lock:
        sys.stdout.write(line + "\n")


def init(service: str, *, sink: Callable[[Event], None] = _stdout, **source: str) -> None:
    global _config
    _config = ({"service": str(service), **{k: str(v) for k, v in source.items()}}, sink)


def context() -> dict[str, str]:
    return _fields.get({}).copy()


@contextmanager
def _activate(fields: dict[str, str], *, inherit: bool = False) -> Iterator[None]:
    token = _fields.set({**_fields.get({}), **fields} if inherit else fields)
    try:
        yield
    finally:
        _fields.reset(token)


def scope(**fields: object):
    return _activate({k: str(v) for k, v in fields.items()}, inherit=True)


def event(name: str, /, **body: Any) -> None:
    if _config is None:
        return
    frame = sys._getframe(1)
    file = os.path.basename(frame.f_code.co_filename)
    component = frame.f_globals.get("__name__", "__main__")
    if component == "__main__":
        component = os.path.splitext(file)[0]
    _emit(name, body, {"component": component, "location": f"{file}:{frame.f_lineno}"})


def _emit(
    name: str,
    body: dict[str, Any],
    source: dict[str, str],
    timestamp_ns: int | None = None,
    *,
    span=None,
) -> None:
    config = _config
    if config is None or _delivering.get():
        return
    configured, sink = config
    origin = source if isinstance(source, _Source) else _Source(source)
    for key, value in configured.items():
        origin.setdefault(key, value)
    origin.observed_ns = time_ns()
    seconds, nanos = divmod(
        origin.observed_ns if timestamp_ns is None else timestamp_ns, 1_000_000_000
    )
    instant = datetime.fromtimestamp(seconds, timezone.utc)
    timestamp = f"{instant:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"
    fields = context()
    identity = span if span is not None else _current_span()
    if identity and identity.is_valid:
        origin.trace = identity.trace_id, identity.span_id, identity.trace_flags
        if span is not None:
            fields.setdefault("trace_id", f"{identity.trace_id:032x}")
            fields.setdefault("span_id", f"{identity.span_id:016x}")
    record = Event(time=timestamp, name=name, source=origin, context=fields, body=body)
    token = _delivering.set(True)
    try:
        sink(record)
    except Exception:
        logging.getLogger(__name__).exception("Could not deliver MonoTelemetry event %s", name)
    finally:
        _delivering.reset(token)
