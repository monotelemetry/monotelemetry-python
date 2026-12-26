import json
import logging
import os
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timezone
from functools import partial
from time import time_ns
from types import TracebackType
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
_delivering = ContextVar("monotelemetry.delivering", default=False)
_stdout_lock = threading.Lock()
_init_lock = threading.Lock()


def _suppressed() -> bool:
    return _delivering.get() or instrumentation_suppressed()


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


def _finish(sink: Sink, *, close: bool) -> bool:
    pending = [sink]
    seen = set()
    success = True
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
            try:
                finish = getattr(output, "close", None) if close else None
                if finish is None:
                    finish = getattr(output, "flush", None)
                if finish is not None and finish() is False:
                    success = False
            except Exception:
                success = False
                with suppress(Exception):
                    logging.getLogger(__name__).exception("Could not drain MonoTelemetry sink")
    finally:
        _delivering.reset(token)
    return success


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
            try:
                target = _select(sink, name)
                if target is not None:
                    selected.append(target)
            except Exception:
                with suppress(Exception):
                    logging.getLogger(__name__).exception(
                        "Could not filter MonoTelemetry event %s", name
                    )
        return partial(self._deliver, selected) if selected else None

    @staticmethod
    def _deliver(sinks: list[Sink], event: Event) -> None:
        for sink in sinks:
            try:
                sink(deepcopy(event))
            except Exception:
                with suppress(Exception):
                    logging.getLogger(__name__).exception(
                        "Could not deliver MonoTelemetry event %s", event["name"]
                    )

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

    def flush(self) -> bool:
        return _finish(self._sink, close=False)

    def close(self) -> bool:
        return _finish(self._sink, close=True)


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
    token = _delivering.set(True)
    try:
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
    except Exception:
        with suppress(Exception):
            logging.getLogger(__name__).exception("Could not deliver MonoTelemetry event %s", name)
    finally:
        _delivering.reset(token)
