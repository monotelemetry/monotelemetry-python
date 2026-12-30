import logging
import os
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from contextvars import ContextVar
from copy import deepcopy
from datetime import UTC, datetime
from functools import partial, wraps
from time import monotonic, time_ns
from types import FunctionType, MethodType, TracebackType
from typing import Any, NamedTuple, TypedDict, TypeVar, cast, overload
from weakref import WeakSet


class Event(TypedDict):
    """One occurrence with a UTC timestamp, name, per-event body, source and shared string fields.

    >>> import monotelemetry as mtel
    >>> events = []
    >>> with mtel.Emitter("uploads", sink=events.append) as app:
    ...     app.event("file.uploaded", size_bytes=4096)
    >>> events[0]["body"]
    {'size_bytes': 4096}
    """

    time: str
    name: str
    body: dict[str, Any]
    source: dict[str, Any]
    context: dict[str, str]


def add_context(event: Event, key: str, value: str) -> Event:
    """Fill a missing, non-empty context key. Existing values win.

    >>> import monotelemetry as mtel
    >>> record = mtel.Event(time="2026-01-01T00:00:00Z", name="file.uploaded",
    ...                     body={}, source={}, context={})
    >>> tagged = mtel.add_context(record, "file_id", "F42")
    >>> tagged["context"], record["context"]
    ({'file_id': 'F42'}, {})
    """
    fields = event["context"]
    if key == "" or key in fields:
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
            if not isinstance(exc, Exception) or isinstance(exc, RecursionError):
                return False
            output = self.output.func if isinstance(self.output, partial) else self.output
            if isinstance(output, MethodType):
                output = output.__self__
            name = output.__name__ if isinstance(output, FunctionType) else type(output).__name__
            reason = type(exc).__name__
            try:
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
            except Exception as error:
                if isinstance(error, RecursionError):
                    raise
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
    """Deliver separate copies to multiple destinations, isolating failures between sinks."""

    def __init__(self, *sinks: Sink):
        """Combine sinks in delivery order.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> archive = []
        >>> sink = mtel.MultiSink(events.append, archive.append)
        >>> with mtel.Emitter(sink=sink) as app:
        ...     app.event("file.uploaded")
        >>> events == archive
        True
        """
        self._sinks = sinks

    def enabled(self, name: str) -> bool:
        """Check whether any destination accepts the event name.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> archive = []
        >>> sink = mtel.MultiSink(events.append, archive.append)
        >>> sink.enabled("file.uploaded")
        True
        """
        try:
            return any(_enabled(sink, name) for sink in self._sinks)
        except Exception as error:
            if isinstance(error, RecursionError):
                raise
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
        """Forward an existing record to the selected sinks.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> archive = []
        >>> sink = mtel.MultiSink(events.append, archive.append)
        >>> record = mtel.Event(time="2026-01-01T00:00:00Z", name="file.uploaded",
        ...                     body={}, source={}, context={})
        >>> sink(record)
        >>> len(events), len(archive)
        (1, 1)
        """
        target = self._select(event["name"])
        if target is not None:
            target(event)


class _Wrapper:
    def __init__(self, sink: Sink):
        """Wrap a destination while keeping its lifecycle under the emitter.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> sink = mtel.TraceIdSink(events.append)
        """
        self._sink = sink

    def enabled(self, name: str) -> bool:
        """Check whether the wrapped destination accepts the name.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> mtel.TraceIdSink(events.append).enabled("file.indexed")
        True
        """
        return _enabled(self._sink, name)

    def _select(self, name: str) -> Sink | None:
        target = _select(self._sink, name)
        return partial(self._deliver, target) if target is not None else None

    def _deliver(self, sink: Sink, event: Event) -> None:
        sink(event)

    def __call__(self, event: Event) -> None:
        """Apply the wrapper to a record before forwarding it.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> record = mtel.Event(time="2026-01-01T00:00:00Z", name="file.uploaded",
        ...                     body={}, source={}, context={})
        >>> sink = mtel.TraceIdSink(events.append)
        >>> sink(record)
        >>> events[0]["name"]
        'file.uploaded'
        """
        target = self._select(event["name"])
        if target is not None:
            target(event)


class MapSink(_Wrapper):
    """Transform a record before the wrapped sink selects it by name."""

    def __init__(self, sink: Sink, transform: Callable[[Event], Event]):
        """Apply transform once before forwarding each event.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> sink = mtel.MapSink(events.append, lambda e: {**e, "name": "public"})
        >>> with mtel.Emitter(sink=sink) as app:
        ...     app.event("internal")
        >>> events[0]["name"]
        'public'
        """
        super().__init__(sink)
        self._transform = transform

    def enabled(self, name: str) -> bool:
        """Defer name filtering until after the transformation.

        >>> import monotelemetry as mtel
        >>> mtel.MapSink(print, lambda e: e).enabled("internal")
        True
        """
        return True

    def _select(self, name: str) -> Sink:
        return self._map

    def _map(self, event: Event) -> None:
        mapped = self._transform(event)
        target = _select(self._sink, mapped["name"])
        if target is not None:
            target(mapped)


class FilterSink(_Wrapper):
    """Route selected events to one sink. Construct with by_name or by_event."""

    @classmethod
    def by_name(cls, sink: Sink, accepts: Callable[[str], bool]) -> "FilterSink":
        """Test the event name before building a record.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> uploads = mtel.FilterSink.by_name(events.append, lambda name: name == "file.uploaded")
        >>> with mtel.Emitter(sink=uploads) as app:
        ...     app.event("file.uploaded")
        ...     app.event("file.indexed")
        >>> [e["name"] for e in events]
        ['file.uploaded']
        """
        return cls(sink, _by_name=accepts)

    @classmethod
    def by_event(cls, sink: Sink, accepts: Callable[[Event], bool]) -> "FilterSink":
        """Test a complete record, including its body, source and context.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> selected = mtel.FilterSink.by_event(
        ...     events.append, lambda e: e["context"].get("file_id") == "F42"
        ... )
        >>> with mtel.Emitter(sink=selected) as app, mtel.scope(file_id="F42"):
        ...     app.event("file.indexed")
        >>> len(events)
        1
        """
        return cls(sink, _by_event=accepts)

    def __init__(
        self,
        sink: Sink,
        *,
        _by_name: Callable[[str], bool] | None = None,
        _by_event: Callable[[Event], bool] | None = None,
    ):
        """Use the public factories to choose when the predicate runs.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> uploads = mtel.FilterSink.by_name(events.append, lambda name: name == "file.uploaded")
        """
        if (_by_name is None) == (_by_event is None):
            raise TypeError("Use FilterSink.by_name or FilterSink.by_event")
        super().__init__(sink)
        self._by_name = _by_name
        self._by_event = _by_event

    def enabled(self, name: str) -> bool:
        """Check the name predicate and the inner sink. Record predicates run later.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> uploads = mtel.FilterSink.by_name(events.append, lambda name: name == "file.uploaded")
        >>> uploads.enabled("file.indexed")
        False
        """
        return (self._by_name is None or self._by_name(name)) and super().enabled(name)

    def _select(self, name: str) -> Sink | None:
        if self._by_name is not None:
            return _select(self._sink, name) if self._by_name(name) else None
        return super()._select(name)

    def _deliver(self, sink: Sink, event: Event) -> None:
        if self._by_event is not None and self._by_event(event):
            sink(event)


class Emitter(AbstractContextManager["Emitter"]):
    """Send events to a sink with fixed source fields. Use a with block to close it on exit.

    >>> import monotelemetry as mtel
    >>> events = []
    >>> with mtel.Emitter("uploads", sink=events.append) as app:
    ...     app.event("file.uploaded", size_bytes=4096)
    >>> events[0]["source"]["service"]
    'uploads'
    """

    def __init__(self, /, service: str | None = None, *, sink: Sink, **source: Any):
        """Create an independent emitter. Extra keyword arguments become source fields.

        A custom sink should treat the event as read-only and copy any nested data
        it needs after returning.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> app = mtel.Emitter("uploads", sink=events.append, region="eu")
        >>> app.event("file.uploaded")
        >>> app.close()
        >>> events[0]["source"]["region"]
        'eu'
        """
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
        """Select this emitter on entry and optionally overlay shared fields until exit.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> with mtel.Emitter("worker", sink=events.append) as app:
        ...     with mtel.scope(project_id="P7"), app.scope(file_id="F42"):
        ...         mtel.event("file.indexed")
        >>> events[0]["context"]
        {'project_id': 'P7', 'file_id': 'F42'}
        """
        token = _local.set(self)
        try:
            with scope(**fields):
                yield self
        finally:
            _local.reset(token)

    def event(self, name: str, /, **body: Any) -> None:
        """Record with this emitter and the active context, regardless of the default emitter.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> with mtel.Emitter("uploads", sink=events.append) as app:
        ...     app.event("file.uploaded", size_bytes=4096)
        >>> events[0]["name"]
        'file.uploaded'
        """
        _emit(self, name, body)

    def flush(self) -> None:
        """Ask the sinks to finish pending writes and keep recording.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> with mtel.Emitter(sink=events.append) as app:
        ...     app.event("file.uploaded")
        ...     app.flush()
        ...     app.event("file.indexed")
        >>> len(events)
        2
        """
        if not self._closed:
            for output in self._outputs:
                _finish(output, close=False)

    def close(self) -> None:
        """Drain outputs and close those not shared by another emitter. Closing the default releases it.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> app = mtel.init("uploads", sink=events.append)
        >>> try:
        ...     mtel.event("file.uploaded")
        ... finally:
        ...     app.close()
        """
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
        """Close the emitter when leaving a with block, including on exceptions.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> with mtel.Emitter("uploads", sink=events.append) as app:
        ...     app.event("file.uploaded", size_bytes=4096)
        >>> len(events)
        1
        """
        self.close()


_emitters = WeakSet[Emitter]()
_local = ContextVar[Emitter]("monotelemetry.emitter")
_default: Emitter | None = None


def _current_emitter() -> Emitter | None:
    return _local.get(_default)


def init(service: str, *, sink: Sink, **source: Any) -> Emitter:
    """Install the default emitter and return it. A second installation before close raises RuntimeError.

    >>> import monotelemetry as mtel
    >>> events = []
    >>> with mtel.init("uploads", sink=events.append):
    ...     mtel.event("file.uploaded")
    >>> events[0]["source"]["service"]
    'uploads'
    """
    global _default
    with _init_lock:
        if _default is not None:
            raise RuntimeError("A global MonoTelemetry emitter is already installed")
        _default = Emitter(service, sink=sink, **source)
        return _default


def _bindings() -> _Bindings:
    return _active.get(None) or _Bindings({}, {})


def context() -> dict[str, str]:
    """Return a copy of the current shared fields.

    >>> import monotelemetry as mtel
    >>> with mtel.scope(file_id="F42"):
    ...     mtel.context()
    {'file_id': 'F42'}
    """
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


_F = TypeVar("_F", bound=Callable[..., Any])


class _Scope(AbstractContextManager[None]):
    def __init__(self, fields: dict[str, str]):
        self._fields = fields
        self._manager = _activate(fields, inherit=True)

    def __enter__(self) -> None:
        self._manager.__enter__()

    def __exit__(self, exc_type, exc, traceback) -> None:
        self._manager.__exit__(exc_type, exc, traceback)

    def __call__(self, func: _F) -> _F:
        return _scoped((), self._fields, func)


@overload
def scope(**fields: str) -> _Scope: ...


@overload
def scope(name: str, /, *names: str, **fields: str) -> Callable[[_F], _F]: ...


def scope(*names: str, **fields: str) -> _Scope | Callable[[_F], _F]:
    """Bind string fields for a block or a function and restore the caller's context on exit.

    Keyword arguments supply literal values. A decorator can also name parameters
    to bind when the sync or async function runs. A literal wins if both supply
    the same key. Empty keys are ignored. Unknown parameter names fail at
    decoration time. Use a with block for generators.

    >>> import monotelemetry as mtel
    >>> @mtel.scope("file_id", channel="api")
    ... def index(file_id, pages):
    ...     mtel.event("file.indexed", page_count=pages)
    >>> events = []
    >>> with mtel.Emitter("indexer", sink=events.append) as app, app.scope():
    ...     with mtel.scope(project_id="P7", file_id="outer"):
    ...         index("F42", pages=3)
    ...         print(mtel.context()["file_id"])
    outer
    >>> events[0]["context"]
    {'project_id': 'P7', 'file_id': 'F42', 'channel': 'api'}
    """
    fields.pop("", None)
    _check_fields(fields)
    if not names:
        return _Scope(fields)
    if any(not isinstance(name, str) for name in names):
        raise TypeError("Parameter names must be strings")
    return partial(_scoped, names, fields)


def _check_fields(fields: dict[str, str]) -> None:
    if any(not isinstance(value, str) for value in fields.values()):
        raise TypeError("Context values must be strings")


def _scoped(names: tuple[str, ...], fields: dict[str, str], func: _F) -> _F:
    import inspect

    if inspect.isgeneratorfunction(func) or inspect.isasyncgenfunction(func):
        raise TypeError("Use an explicit scope around generator iteration")
    sig = None
    defaults = {}
    if names:
        if sys.version_info >= (3, 14):
            from annotationlib import Format

            sig = inspect.signature(func, annotation_format=Format.STRING)
        else:
            sig = inspect.signature(func)
        for name in names:
            if name == "":
                continue
            param = sig.parameters.get(name)
            if param is None:
                raise TypeError(f"Unknown parameter {name!r}")
            if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                raise TypeError(f"Cannot bind variadic parameter {name!r} as a context string")
            defaults[name] = param.default

    def scope_for(args, kwargs):
        if sig is None:
            return _activate(fields, inherit=True)
        bound = sig.bind(*args, **kwargs).arguments
        values = {name: bound.get(name, default) for name, default in defaults.items()}
        values.update(fields)
        _check_fields(values)
        return _activate(values, inherit=True)

    if inspect.iscoroutinefunction(func):

        @wraps(func)
        async def run_async(*args, **kwargs):
            with scope_for(args, kwargs):
                return await func(*args, **kwargs)

        return cast(_F, run_async)

    @wraps(func)
    def run(*args, **kwargs):
        with scope_for(args, kwargs):
            return func(*args, **kwargs)

    return cast(_F, run)


def event(name: str, /, **body: Any) -> None:
    """Record with the local or default emitter. Without either, the call has no effect.

    >>> import monotelemetry as mtel
    >>> events = []
    >>> with mtel.init("uploads", sink=events.append), mtel.scope(file_id="F42"):
    ...     mtel.event("file.indexed", page_count=3)
    >>> events[0]["body"], events[0]["context"]
    ({'page_count': 3}, {'file_id': 'F42'})
    """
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
        origin = {**source, **emitter._source}
        seconds, nanos = divmod(time_ns() if timestamp_ns is None else timestamp_ns, 1_000_000_000)
        instant = datetime.fromtimestamp(seconds, UTC)
        timestamp = f"{instant:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"
        record = Event(
            time=timestamp,
            name=name,
            body=body,
            source=origin,
            context=context() if fields is None else fields,
        )
        target(record)
