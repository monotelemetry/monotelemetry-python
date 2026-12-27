import logging
import os
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timezone
from functools import partial
from time import monotonic, time_ns
from types import FunctionType, MethodType, TracebackType
from typing import Any, NamedTuple, TypedDict
from weakref import WeakSet


class _Source(dict[str, Any]):
    observed_ns: int


class Event(TypedDict):
    time: str
    name: str
    body: dict[str, Any]
    source: dict[str, Any]
    context: dict[str, str]


def add_context(event: Event, key: str, value: str) -> Event:
    fields = event["context"]
    if key in fields:
        return event
    if not isinstance(key, str) or not isinstance(value, str):
        raise TypeError("Context keys and values must be strings")
    return {**event, "context": {**fields, key: value}}


class _Bindings(NamedTuple):
    values: dict[str, str]
    metadata: dict[str, str]


_active: ContextVar[_Bindings] = ContextVar("monotelemetry.context")
_delivering: ContextVar[bool] = ContextVar("monotelemetry.delivering", default=False)
_init_lock = threading.RLock()


Sink = Callable[[Event], None]


def _enabled(sink: Sink, name: str) -> bool:
    check = getattr(sink, "enabled", None)
    return check is None or check(name)


def _select(sink: Sink, name: str) -> Sink | None:
    if isinstance(sink, (MultiSink, _Wrapper)):
        return sink._select(name)
    return sink if _enabled(sink, name) else None


_recent: dict[str, float] = {}
_warn_lock = threading.Lock()


def _warn(message: str, batch_size: int | None = None) -> None:
    with _warn_lock:
        now = monotonic()
        if now < _recent.get(message, 0):
            return
        if len(_recent) >= 64:
            del _recent[next(iter(_recent))]
        _recent[message] = now + 60
    if batch_size is not None:
        message += f" [batch size: {batch_size}]"
    with suppress(OSError):
        os.write(2, f"MonoTelemetry: {message}\n".encode("utf-8", "replace"))


class _Isolate:
    def __init__(self, output: object, action: str, *, batch_size: int | None = None):
        self.output = output
        self.action = action
        self.batch_size = batch_size

    def __enter__(self):
        self.token = _delivering.set(True)

    def __exit__(self, exc_type, exc, traceback) -> bool:
        try:
            if not isinstance(exc, Exception):
                return False
            output = self.output.func if isinstance(self.output, partial) else self.output
            if isinstance(output, MethodType):
                output = output.__self__
            name = output.__name__ if isinstance(output, FunctionType) else type(output).__name__
            reason = type(exc).__name__
            with suppress(Exception):
                status = getattr(exc, "http_status", None)
                sqlstate = getattr(exc, "sqlstate", None)
                if self.batch_size and sqlstate in ("40001", "40P01"):
                    reason += f" after retries, SQLSTATE {sqlstate}"
                elif isinstance(status, int) and 400 <= status < 600:
                    reason = f"HTTP {status}"
                elif reason in ("UndefinedTable", "CatalogException") and "does not exist" in str(
                    exc
                ):
                    reason = "table does not exist"
                elif isinstance(exc, TimeoutError):
                    reason = "write timed out"
                elif isinstance(exc, ConnectionRefusedError):
                    reason = "connection refused"
            _warn(f"{name} {self.action} ({reason})", self.batch_size)
            return True
        finally:
            _delivering.reset(self.token)


def _outputs(sink: Sink) -> Iterator[Sink]:
    pending = [sink]
    seen = set()
    while pending:
        output = pending.pop()
        if id(output) in seen:
            continue
        seen.add(id(output))
        if isinstance(output, MultiSink):
            pending.extend(reversed(output._sinks))
            continue
        if isinstance(output, _Wrapper):
            pending.append(output._sink)
            continue
        yield output


def _finish(output: Sink, *, close: bool) -> None:
    with _Isolate(output, "close failed" if close else "flush failed"):
        finish = getattr(output, "close", None) if close else None
        if finish is None:
            finish = getattr(output, "flush", None)
        if finish is not None and finish() is False:
            _warn(f"{type(output).__name__} could not finish pending writes")


class MultiSink:
    def __init__(self, *sinks: Sink):
        self._sinks = sinks

    def enabled(self, name: str) -> bool:
        with suppress(Exception):
            return any(_enabled(sink, name) for sink in self._sinks)
        return True

    def _select(self, name: str) -> Sink | None:
        selected = []
        for sink in self._sinks:
            with _Isolate(sink, "filter failed"):
                target = _select(sink, name)
                if target is not None:
                    selected.append(target)
        return partial(self._deliver, selected) if selected else None

    @staticmethod
    def _deliver(sinks: list[Sink], event: Event) -> None:
        for sink in sinks:
            with _Isolate(sink, "delivery failed"):
                sink(deepcopy(event))

    def __call__(self, event: Event) -> None:
        target = self._select(event["name"])
        if target is not None:
            target(event)


class _Wrapper:
    def __init__(self, sink: Sink):
        self._sink = sink

    def enabled(self, name: str) -> bool:
        return _enabled(self._sink, name)

    def _select(self, name: str) -> Sink | None:
        target = _select(self._sink, name)
        return partial(self._deliver, target) if target is not None else None

    def _deliver(self, sink: Sink, event: Event) -> None:
        sink(event)

    def __call__(self, event: Event) -> None:
        target = self._select(event["name"])
        if target is not None:
            target(event)


class FilterSink(_Wrapper):
    @classmethod
    def by_name(cls, sink: Sink, accepts: Callable[[str], bool]) -> "FilterSink":
        return cls(sink, _by_name=accepts)

    @classmethod
    def by_event(cls, sink: Sink, accepts: Callable[[Event], bool]) -> "FilterSink":
        return cls(sink, _by_event=accepts)

    def __init__(
        self,
        sink: Sink,
        *,
        _by_name: Callable[[str], bool] | None = None,
        _by_event: Callable[[Event], bool] | None = None,
    ):
        if (_by_name is None) == (_by_event is None):
            raise TypeError("Use FilterSink.by_name or FilterSink.by_event")
        super().__init__(sink)
        self._by_name = _by_name
        self._by_event = _by_event

    def enabled(self, name: str) -> bool:
        return (self._by_name is None or self._by_name(name)) and super().enabled(name)

    def _select(self, name: str) -> Sink | None:
        if self._by_name is not None:
            return _select(self._sink, name) if self._by_name(name) else None
        return super()._select(name)

    def _deliver(self, sink: Sink, event: Event) -> None:
        if self._by_event is not None and self._by_event(event):
            sink(event)


class Emitter(AbstractContextManager["Emitter"]):
    def __init__(self, /, service: str | None = None, *, sink: Sink, **source: Any):
        if not callable(sink):
            raise TypeError("sink must be callable")
        self._source = deepcopy(source)
        if service is not None:
            self._source["service"] = service
        self._sink = sink
        self._outputs = tuple(_outputs(sink))
        self._closed = False
        with _init_lock:
            _emitters.add(self)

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

    def flush(self) -> None:
        if not self._closed:
            for output in self._outputs:
                _finish(output, close=False)

    def close(self) -> None:
        global _default
        with _init_lock:
            if self._closed:
                return
            self._closed = True
            _emitters.discard(self)
            if _default is self:
                _default = None
            shared = {id(output) for app in _emitters for output in app._outputs}
        for output in self._outputs:
            _finish(output, close=id(output) not in shared)

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


_emitters = WeakSet[Emitter]()
_local = ContextVar[Emitter]("monotelemetry.emitter")
_default: Emitter | None = None


def _current_emitter() -> Emitter | None:
    return _local.get(_default)


def init(service: str, *, sink: Sink, **source: Any) -> Emitter:
    global _default
    with _init_lock:
        if _default is not None:
            raise RuntimeError("A global MonoTelemetry emitter is already installed")
        _default = Emitter(service, sink=sink, **source)
        return _default


def _bindings() -> _Bindings:
    return _active.get(None) or _Bindings({}, {})


def context() -> dict[str, str]:
    return _bindings().values.copy()


@contextmanager
def _activate(
    fields: dict[str, str], metadata: dict[str, str] | None = None, *, inherit: bool = False
) -> Iterator[None]:
    if inherit:
        current = _bindings()
        metadata = {key: value for key, value in current.metadata.items() if key not in fields}
        fields = {**current.values, **fields}
    token = _active.set(_Bindings(fields, metadata or {}))
    try:
        yield
    finally:
        _active.reset(token)


def scope(**fields: str) -> AbstractContextManager[None]:
    if any(not isinstance(value, str) for value in fields.values()):
        raise TypeError("Context values must be strings")
    return _activate(fields, inherit=True)


def event(name: str, /, **body: Any) -> None:
    emitter = _current_emitter()
    if emitter is not None:
        _emit(emitter, name, body)


def _exception(exc: BaseException, traceback: TracebackType | None) -> dict[str, str]:
    cls = type(exc)
    name = (
        cls.__qualname__ if cls.__module__ == "builtins" else f"{cls.__module__}.{cls.__qualname__}"
    )
    return {
        "exc_type": name,
        "exc_message": str(exc),
        "exc_text": logging.Formatter().formatException((cls, exc, traceback)),
    }


def _emit(
    emitter: Emitter,
    name: str,
    body: dict[str, Any],
    source: dict[str, Any] | None = None,
    timestamp_ns: int | None = None,
    *,
    fields: dict[str, str] | None = None,
) -> None:
    if _delivering.get():
        return
    if emitter._closed:
        _warn("dropped an event because the emitter is closed")
        return
    with _Isolate(emitter._sink, "delivery failed"):
        target = _select(emitter._sink, name)
        if target is None:
            return
        if source is None:
            for key, value in body.items():
                if isinstance(value, BaseException):
                    body[key] = _exception(value, value.__traceback__)
            frame = sys._getframe(2)
            file = os.path.basename(frame.f_code.co_filename)
            component = frame.f_globals.get("__name__", "__main__")
            if component == "__main__":
                component = os.path.splitext(file)[0]
            source = {"component": component, "code_location": f"{file}:{frame.f_lineno}"}
        origin = source if isinstance(source, _Source) else _Source(source)
        origin.update(emitter._source)
        origin.observed_ns = time_ns()
        seconds, nanos = divmod(
            origin.observed_ns if timestamp_ns is None else timestamp_ns, 1_000_000_000
        )
        instant = datetime.fromtimestamp(seconds, timezone.utc)
        timestamp = f"{instant:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"
        if fields is None:
            fields = context()
        record = Event(time=timestamp, name=name, body=body, source=origin, context=fields)
        target(record)
