import json
import logging
import os
import sys
import threading
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timezone
from functools import partial
from time import time_ns
from types import FunctionType, TracebackType
from typing import Any, NamedTuple, TypedDict

from ._otel import _Source, attach_span, instrumentation_suppressed


class Event(TypedDict):
    time: str
    name: str
    body: dict[str, Any]
    source: dict[str, Any]
    context: dict[str, str]


class _Bindings(NamedTuple):
    values: dict[str, str]
    metadata: dict[str, str]


_active: ContextVar[_Bindings] = ContextVar("monotelemetry.context")
_delivering: "ContextVar[bool | Emitter]" = ContextVar("monotelemetry.delivering", default=False)
_stdout_lock = threading.Lock()
_init_lock = threading.Lock()


def _suppressed() -> bool:
    return bool(_delivering.get()) or instrumentation_suppressed()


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


def _select(sink: Sink, name: str) -> Sink | None:
    if isinstance(sink, (MultiSink, _Wrapper)):
        return sink._select(name)
    return sink if _enabled(sink, name) else None


class _Attempt:
    error: type[Exception] | None = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback) -> bool:
        if isinstance(exc, Exception):
            self.error = type(exc)
            return True
        return False


@contextmanager
def _isolate(output: object, action: str, owner: "Emitter | None" = None):
    token = _delivering.set(owner) if owner is not None else None
    try:
        with _Attempt() as attempt:
            yield
        if attempt.error is not None:
            emitter = _delivering.get()
            if isinstance(emitter, Emitter):
                name = (
                    output.__name__ if isinstance(output, FunctionType) else type(output).__name__
                )
                with emitter._lock:
                    emitter._failures[f"{name} {action} failed ({attempt.error.__name__})"] += 1
    finally:
        if token is not None:
            _delivering.reset(token)


def _finish(sink: Sink, *, close: bool, errors: list[str]) -> None:
    from ._database import BatchSink

    pending = [sink]
    seen = set()
    timed_out = False
    token = _delivering.set(True)
    try:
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
            if isinstance(output, BatchSink):
                try:
                    if close:
                        output.close()
                    else:
                        output.flush()
                except OSError as exc:
                    errors.append(str(exc))
                    timed_out |= isinstance(exc, TimeoutError)
                continue
            with _Attempt() as attempt:
                finish = getattr(output, "close", None) if close else None
                if finish is None:
                    finish = getattr(output, "flush", None)
                if finish is not None and finish() is False:
                    errors.append(f"{type(output).__name__} failed to drain")
            if attempt.error is not None:
                errors.append(f"{type(output).__name__} failed to drain ({attempt.error.__name__})")
                timed_out |= issubclass(attempt.error, TimeoutError)
    finally:
        _delivering.reset(token)
    if errors:
        error = TimeoutError if timed_out else OSError
        raise error("\n".join(errors))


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
            with _isolate(sink, "filter"):
                target = _select(sink, name)
                if target is not None:
                    selected.append(target)
        return partial(self._deliver, selected) if selected else None

    @staticmethod
    def _deliver(sinks: list[Sink], event: Event) -> None:
        for sink in sinks:
            with _isolate(sink, "delivery"):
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


class NameFilterSink(_Wrapper):
    def __init__(self, sink: Sink, accepts: Callable[[str], bool]):
        super().__init__(sink)
        self._accepts = accepts

    def enabled(self, name: str) -> bool:
        return self._accepts(name) and super().enabled(name)

    def _select(self, name: str) -> Sink | None:
        return _select(self._sink, name) if self._accepts(name) else None


class FilterSink(_Wrapper):
    def __init__(self, sink: Sink, accepts: Callable[[Event], bool]):
        super().__init__(sink)
        self._accepts = accepts

    def _deliver(self, sink: Sink, event: Event) -> None:
        if self._accepts(event):
            sink(event)


class Emitter(AbstractContextManager):
    def __init__(self, /, service: str, *, sink: Sink = _stdout, **source: Any):
        self._source = {"service": service, **deepcopy(source)}
        self._sink = sink
        self._lock = threading.Lock()
        self._failures: Counter[str] = Counter()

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

    def _drain(self, *, close: bool) -> None:
        with self._lock:
            errors = [
                f"{reason} ({count} times)" if count > 1 else reason
                for reason, count in self._failures.items()
            ]
            self._failures.clear()
        _finish(self._sink, close=close, errors=errors)

    def flush(self) -> None:
        self._drain(close=False)

    def close(self) -> None:
        global _default
        with _init_lock:
            if _default is self:
                _default = None
        self._drain(close=True)

    def __exit__(self, exc_type, exc, traceback) -> None:
        if exc_type is None:
            self.close()
        else:
            with suppress(OSError):
                self.close()


_local = ContextVar[Emitter]("monotelemetry.emitter")
_default: Emitter | None = None


def _current_emitter() -> Emitter | None:
    return _local.get(_default)


def init(service: str, *, sink: Sink = _stdout, **source: Any) -> Emitter:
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


def scope(**fields: str):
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
    span=None,
) -> None:
    if _delivering.get():
        return
    with _isolate(emitter._sink, "delivery", emitter):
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
            source = {"component": component, "location": f"{file}:{frame.f_lineno}"}
        origin = source if isinstance(source, _Source) else _Source(source)
        origin.update(emitter._source)
        origin.observed_ns = time_ns()
        seconds, nanos = divmod(
            origin.observed_ns if timestamp_ns is None else timestamp_ns, 1_000_000_000
        )
        instant = datetime.fromtimestamp(seconds, timezone.utc)
        timestamp = f"{instant:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"
        fields = context()
        attach_span(origin, fields, span)
        record = Event(time=timestamp, name=name, body=body, source=origin, context=fields)
        target(record)
