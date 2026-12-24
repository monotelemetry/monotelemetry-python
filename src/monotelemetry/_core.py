import json
import logging
import os
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any, TypedDict


class Event(TypedDict):
    time: str
    name: str
    source: dict[str, str]
    context: dict[str, str]
    body: dict[str, Any]


_fields: ContextVar[dict[str, str]] = ContextVar("monotelemetry.context")
_delivering = ContextVar("monotelemetry.delivering", default=False)
_config: tuple[dict[str, str], Callable[[Event], None]] | None = None


def _stdout(record: Event) -> None:
    print(json.dumps(record, ensure_ascii=False, allow_nan=False, separators=(",", ":")))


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
    name: str, body: dict[str, Any], source: dict[str, str], timestamp_ns: int | None = None
) -> None:
    config = _config
    if config is None or _delivering.get():
        return
    configured, sink = config
    if timestamp_ns is None:
        timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    else:
        seconds, nanos = divmod(timestamp_ns, 1_000_000_000)
        instant = datetime.fromtimestamp(seconds, timezone.utc)
        timestamp = f"{instant:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"
    record = Event(
        time=timestamp, name=name, source={**configured, **source}, context=context(), body=body
    )
    token = _delivering.set(True)
    try:
        sink(record)
    except Exception:
        logging.getLogger(__name__).exception("Could not deliver MonoTelemetry event %s", name)
    finally:
        _delivering.reset(token)
