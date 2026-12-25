import json
import logging
import os
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timezone
from time import time_ns
from typing import Any, TypedDict

try:
    from opentelemetry.context import _SUPPRESS_INSTRUMENTATION_KEY, get_value
    from opentelemetry.trace import get_current_span
except ImportError:
    get_current_span = None
    get_value = None


class Event(TypedDict):
    time: str
    name: str
    body: dict[str, Any]
    source: dict[str, Any]
    context: dict[str, str]


class _Source(dict[str, Any]):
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
_stdout_lock = threading.Lock()
_init_lock = threading.Lock()


def _suppressed() -> bool:
    return _delivering.get() or (
        get_value is not None and bool(get_value(_SUPPRESS_INSTRUMENTATION_KEY))
    )


def _stdout(record: Event) -> None:
    line = json.dumps(
        record, default=str, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    )
    with _stdout_lock:
        sys.stdout.write(line + "\n")


Sink = Callable[[Event], None]


def _enabled(sink: Sink, name: str) -> bool:
    check = getattr(sink, "enabled", None)
    return check is None or check(name)


class MultiSink:
    def __init__(self, *sinks: Sink):
        self._sinks = sinks

    def enabled(self, name: str) -> bool:
        return any(_enabled(sink, name) for sink in self._sinks)

    def __call__(self, event: Event) -> None:
        for sink in self._sinks:
            try:
                if _enabled(sink, event["name"]):
                    sink(deepcopy(event))
            except Exception:
                logging.getLogger(__name__).exception(
                    "Could not deliver MonoTelemetry event %s", event["name"]
                )


class NameFilterSink:
    def __init__(self, sink: Sink, accepts: Callable[[str], bool]):
        self._sink = sink
        self._accepts = accepts

    def enabled(self, name: str) -> bool:
        return self._accepts(name) and _enabled(self._sink, name)

    def __call__(self, event: Event) -> None:
        if self._accepts(event["name"]):
            self._sink(event)


class FilterSink:
    def __init__(self, sink: Sink, accepts: Callable[[Event], bool]):
        self._sink = sink
        self._accepts = accepts

    def enabled(self, name: str) -> bool:
        return _enabled(self._sink, name)

    def __call__(self, event: Event) -> None:
        if self._accepts(event):
            self._sink(event)


class Emitter:
    def __init__(self, /, service: str, *, sink: Sink = _stdout, **source: Any):
        self._source = {"service": service, **deepcopy(source)}
        self._sink = sink

    @contextmanager
    def scope(self, /, **fields: str) -> Iterator["Emitter"]:
        token = _local.set(self)
        try:
            with scope(**fields):
                yield self
        finally:
            _local.reset(token)

    def event(self, name: str, /, **body: Any) -> None:
        _emit(self, name, body)


_local = ContextVar[Emitter]("monotelemetry.emitter")
_default: Emitter | None = None


def _current_emitter() -> Emitter | None:
    return _local.get(_default)


def init(service: str, *, sink: Sink = _stdout, **source: Any) -> None:
    global _default
    with _init_lock:
        if _default is not None:
            raise RuntimeError("A global MonoTelemetry emitter is already installed")
        _default = Emitter(service, sink=sink, **source)


def context() -> dict[str, str]:
    return _fields.get({}).copy()


@contextmanager
def _activate(fields: dict[str, str], *, inherit: bool = False) -> Iterator[None]:
    token = _fields.set({**_fields.get({}), **fields} if inherit else fields)
    try:
        yield
    finally:
        _fields.reset(token)


def scope(**fields: str):
    if any(not isinstance(value, str) for value in fields.values()):
        raise TypeError("Context values must be strings")
    return _activate(fields, inherit=True)


def event(name: str, /, **body: Any) -> None:
    emitter = _current_emitter()
    if emitter is not None:
        _emit(emitter, name, body)


def _emit(
    emitter: Emitter,
    name: str,
    body: dict[str, Any],
    source: dict[str, Any] | None = None,
    timestamp_ns: int | None = None,
    *,
    span=None,
) -> None:
    if _delivering.get():
        return
    token = _delivering.set(True)
    try:
        if not _enabled(emitter._sink, name):
            return
        if source is None:
            frame = sys._getframe(2)
            file = os.path.basename(frame.f_code.co_filename)
            component = frame.f_globals.get("__name__", "__main__")
            if component == "__main__":
                component = os.path.splitext(file)[0]
            source = {"component": component, "location": f"{file}:{frame.f_lineno}"}
        origin = source if isinstance(source, _Source) else _Source(source)
        for key, value in emitter._source.items():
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
        record = Event(time=timestamp, name=name, body=body, source=origin, context=fields)
        emitter._sink(record)
    except Exception:
        logging.getLogger(__name__).exception("Could not deliver MonoTelemetry event %s", name)
    finally:
        _delivering.reset(token)
