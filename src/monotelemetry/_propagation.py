"""Carry shared fields as W3C Baggage and forward Trace Context on trusted calls."""

import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from typing import cast, overload
from urllib.parse import quote, unquote

from ._core import Event, Sink, _activate, _Bindings, _bindings, _Wrapper

_Headers = Mapping[str, str | bytes] | Iterable[tuple[str, str | bytes]]
_VALID_KEY = re.compile(r"[a-zA-Z0-9!#$%&'*+.^_`|~-]+")
_INVALID_VALUE = re.compile(r'[^\x21-\x7e]|["\\,;]|%(?![a-fA-F0-9]{2})')
_PARENT = re.compile(r"[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(?:-[!-~]+)?")
_STATE_KEY = re.compile(
    r"[a-z][a-z0-9_*/-]{0,255}|[a-z0-9][a-z0-9_*/-]{0,240}@[a-z][a-z0-9_*/-]{0,13}"
)
_REMOTE: ContextVar[tuple[str, str] | None] = ContextVar("monotelemetry.remote", default=None)


def _header_items(headers: _Headers) -> Iterable[tuple[str, str | bytes]]:
    if isinstance(headers, Mapping):
        return cast(Mapping[str, str | bytes], headers).items()
    return headers


def _properties(parts: list[str]) -> str | None:
    result = []
    for part in parts:
        key, sep, value = part.partition("=")
        key = key.strip(" \t")
        value = value.strip(" \t")
        if not _VALID_KEY.fullmatch(key) or _INVALID_VALUE.search(value):
            return None
        result.append(f";{key}{sep}{value}")
    return "".join(result)


def _valid_state(state: str) -> bool:
    if len(state) > 8192:
        return False
    seen = set()
    for member in state.split(","):
        member = member.strip(" \t")
        if not member:
            continue
        key, _, value = member.partition("=")
        if len(seen) >= 32 or key in seen or not _STATE_KEY.fullmatch(key):
            return False
        if "=" in value or not re.fullmatch(r"[ -~]{1,256}", value):
            return False
        seen.add(key)
    return bool(seen)


@contextmanager
def _bind(bindings: _Bindings, remote: tuple[str, str] | None) -> Iterator[None]:
    local = _bindings()
    metadata = {k: v for k, v in bindings.metadata.items() if k not in local.values}
    metadata.update(local.metadata)
    token = _REMOTE.set(remote)
    try:
        with _activate({**bindings.values, **local.values}, metadata):
            yield
    finally:
        _REMOTE.reset(token)


class TraceIdSink(_Wrapper):
    """Copy the incoming W3C trace ID when both trace_id and span_id are absent.

    >>> import monotelemetry as mtel
    >>> events = []
    >>> parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    >>> with mtel.receive({"traceparent": parent}):
    ...     with mtel.Emitter(sink=mtel.TraceIdSink(events.append)) as app:
    ...         app.event("file.indexed")
    >>> events[0]["context"]["trace_id"]
    '4bf92f3577b34da6a3ce929d0e0e4736'
    """

    def _deliver(self, sink: Sink, event: Event) -> None:
        remote = _REMOTE.get()
        fields = event["context"]
        if remote and "trace_id" not in fields and "span_id" not in fields:
            event = {**event, "context": {**fields, "trace_id": remote[0][3:35]}}
        sink(event)


def _baggage(existing: str) -> str | None:
    values, properties = _bindings()
    size = len(existing.encode("utf-8", errors="replace"))
    if size >= 8192:
        return None
    members = existing.split(",") if existing else []
    used = {member.partition("=")[0].strip() for member in members}
    additional = []
    for key in sorted(values.keys() - used):
        value = values[key]
        if not _VALID_KEY.fullmatch(key):
            continue
        if len(members) + len(additional) >= 64 or size + len(key) + 1 + len(value) > 8192:
            return None
        try:
            member = f"{key}={quote(value, safe='')}" + properties.get(key, "")
        except UnicodeEncodeError:
            continue
        length = len(member) + int(size > 0)
        if size + length > 8192:
            return None
        additional.append(member)
        size += length
    return ",".join(([existing] if existing else []) + additional)


def _decode(headers: Iterable[str]) -> _Bindings:
    fields: dict[str, str] = {}
    properties: dict[str, str] = {}
    size = count = 0
    for header in headers:
        if len(header) > 8192:
            return _Bindings({}, {})
        size += len(header.encode("utf-8", errors="replace")) + int(count > 0)
        if size > 8192:
            return _Bindings({}, {})
        for member in header.split(",", 64):
            count += 1
            if count > 64:
                return _Bindings({}, {})
            pair, *parts = member.split(";")
            key, sep, value = pair.partition("=")
            key = key.strip(" \t")
            value = value.strip(" \t")
            if not sep or not _VALID_KEY.fullmatch(key) or _INVALID_VALUE.search(value):
                continue
            suffix = _properties(parts)
            if suffix is None:
                continue
            fields[key] = unquote(value)
            if suffix:
                properties[key] = suffix
            else:
                properties.pop(key, None)
    return _Bindings(fields, properties)


def _incoming(
    headers: Iterable[tuple[str, str | bytes]],
) -> tuple[_Bindings, tuple[str, str] | None]:
    baggage, parents, states = [], [], []
    for key, value in headers:
        key = key.lower()
        if isinstance(value, bytes):
            if key not in ("baggage", "traceparent", "tracestate") or not value.isascii():
                continue
            value = value.decode("ascii")
        if key == "baggage":
            baggage.append(value)
        elif key == "traceparent":
            parents.append(value.strip(" \t"))
        elif key == "tracestate":
            states.append(value)
    fields = _decode(baggage)
    if len(parents) != 1:
        return fields, None
    parent = parents[0]
    if (
        len(parent) > 512
        or "," in parent
        or not _PARENT.fullmatch(parent)
        or parent.startswith("ff")
        or (parent.startswith("00") and len(parent) != 55)
        or parent[3:35] == "0" * 32
        or parent[36:52] == "0" * 16
    ):
        return fields, None
    state = ",".join(states)
    return fields, (parent, state if _valid_state(state) else "")


def receive(headers: _Headers) -> AbstractContextManager[None]:
    """Bind incoming fields for the block, preserving local values and restoring them on exit.

    >>> import monotelemetry as mtel
    >>> with mtel.receive({"baggage": "file_id=F42"}):
    ...     mtel.context()
    {'file_id': 'F42'}
    """
    return _bind(*_incoming(_header_items(headers)))


@overload
def inject_headers(headers: None = None) -> dict[str, str]: ...


@overload
def inject_headers(headers: Mapping[str, str | bytes]) -> dict[str, str | bytes]: ...


@overload
def inject_headers(headers: Iterable[tuple[str, str | bytes]]) -> list[tuple[str, str | bytes]]: ...


def inject_headers(
    headers: _Headers | None = None,
) -> dict[str, str | bytes] | list[tuple[str, str | bytes]]:
    """Copy outgoing headers and add missing fields. Either trace header prevents trace injection.

    A mapping or no argument returns a dictionary. Pass pairs to preserve repeated headers
    in a list. Header names match case-insensitively. Existing baggage members win.

    >>> import monotelemetry as mtel
    >>> headers = {"Baggage": "project_id=P7", "Accept": "application/json"}
    >>> with mtel.scope(file_id="F42"):
    ...     outgoing = mtel.inject_headers(headers)
    >>> outgoing["Baggage"], outgoing["Accept"]
    ('project_id=P7,file_id=F42', 'application/json')
    """
    if headers is None:
        return _header_updates(())
    items = list(_header_items(headers))
    updates = _header_updates(items)
    replaced = set()
    result: list[tuple[str, str | bytes]] = []
    for key, value in items:
        name = key.lower()
        if name not in updates:
            result.append((key, value))
        elif name not in replaced:
            result.append((key, updates[name]))
            replaced.add(name)
    result.extend((key, value) for key, value in updates.items() if key not in replaced)
    return dict(result) if isinstance(headers, Mapping) else result


def _header_updates(headers: Iterable[tuple[str, str | bytes]]) -> dict[str, str]:
    baggage: list[str] | None = []
    has_trace = False
    for key, value in headers:
        key = key.lower()
        if key in ("traceparent", "tracestate"):
            has_trace = True
        elif key == "baggage" and baggage is not None:
            if isinstance(value, bytes):
                if not value.isascii():
                    baggage = None
                    continue
                value = value.decode("ascii")
            baggage.append(value)
    result = {}
    if baggage is not None:
        existing = ",".join(baggage)
        value = _baggage(existing)
        if value is not None and (value != existing or len(baggage) > 1):
            result["baggage"] = value
    remote = _REMOTE.get()
    if remote and not has_trace:
        parent, state = remote
        result["traceparent"] = parent
        if state:
            result["tracestate"] = state
    return result
