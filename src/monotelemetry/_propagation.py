"""Carry shared fields as W3C Baggage and forward Trace Context on trusted calls."""

import re
from collections.abc import Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from contextvars import copy_context
from typing import Literal, cast, overload
from urllib.parse import quote, unquote

from ._core import _activate, _Bindings, _bindings
from .tracecontext import _REMOTE, _parse

_Headers = Mapping[str, str | bytes] | Iterable[tuple[str, str | bytes]]
_VALID_KEY = re.compile(r"[a-zA-Z0-9!#$%&'*+.^_`|~-]+")
_INVALID_VALUE = re.compile(r'[^\x21-\x7e]|["\\,;]|%(?![a-fA-F0-9]{2})')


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


@contextmanager
def _bind(bindings: _Bindings, remote: tuple[str, str] | None | Literal[False]) -> Iterator[None]:
    local = _bindings()
    metadata = {k: v for k, v in bindings.metadata.items() if k not in local.values}
    metadata.update(local.metadata)
    token = _REMOTE.set(remote) if remote is not False else None
    try:
        with _activate({**bindings.values, **local.values}, metadata):
            yield
    finally:
        if token is not None:
            _REMOTE.reset(token)


def _iterate(stream):
    ctx = copy_context()
    try:
        while True:
            try:
                chunk = ctx.run(next, stream)
            except StopIteration:
                return
            yield chunk
    finally:
        ctx.run(stream.close)


def _baggage(existing: str) -> str | None:
    values, properties = _bindings()
    size = len(existing.encode("utf-8", errors="replace"))
    if size >= 8192:
        return None
    members = existing.split(",") if existing else []
    used = _decode([existing]).values.keys() if existing else set()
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
    headers: Iterable[tuple[str, str | bytes]], *, baggage: bool = True, trace_context: bool = True
) -> tuple[_Bindings, tuple[str, str] | None | Literal[False]]:
    members, parents, states = [], [], []
    for key, value in headers:
        key = key.lower()
        if isinstance(value, bytes):
            if key not in ("baggage", "traceparent", "tracestate") or not value.isascii():
                continue
            value = value.decode("ascii")
        if key == "baggage" and baggage:
            members.append(value)
        elif trace_context and key == "traceparent":
            parents.append(value.strip(" \t"))
        elif trace_context and key == "tracestate":
            states.append(value)
    return _decode(members), _parse(parents, states) if trace_context else False


def receive(
    headers: _Headers, *, baggage: bool = True, trace_context: bool = True
) -> AbstractContextManager[None]:
    """Bind incoming fields for the block, preserving local values and restoring them on exit.

    With trace forwarding enabled, only a valid version 00 traceparent carries trace state.

    >>> import monotelemetry as mtel
    >>> with mtel.receive({"baggage": "file_id=F42"}):
    ...     mtel.context()
    {'file_id': 'F42'}
    """
    return _bind(*_incoming(_header_items(headers), baggage=baggage, trace_context=trace_context))


@overload
def inject_headers(
    headers: None = None, *, baggage: bool = True, trace_context: bool = True
) -> dict[str, str]: ...


@overload
def inject_headers(
    headers: Mapping[str, str | bytes], *, baggage: bool = True, trace_context: bool = True
) -> dict[str, str | bytes]: ...


@overload
def inject_headers(
    headers: Iterable[tuple[str, str | bytes]], *, baggage: bool = True, trace_context: bool = True
) -> list[tuple[str, str | bytes]]: ...


def inject_headers(
    headers: _Headers | None = None,
    *,
    baggage: bool = True,
    trace_context: bool = True,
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
        return _header_updates((), baggage=baggage, trace_context=trace_context)
    items = list(_header_items(headers))
    updates = _header_updates(items, baggage=baggage, trace_context=trace_context)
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


def _header_updates(
    headers: Iterable[tuple[str, str | bytes]], *, baggage: bool = True, trace_context: bool = True
) -> dict[str, str]:
    members: list[str] | None = [] if baggage else None
    has_trace = False
    for key, value in headers:
        key = key.lower()
        if key in ("traceparent", "tracestate"):
            has_trace = True
        elif key == "baggage" and members is not None:
            if isinstance(value, bytes):
                if not value.isascii():
                    members = None
                    continue
                value = value.decode("ascii")
            members.append(value)
    result = {}
    if members is not None:
        existing = ",".join(members)
        value = _baggage(existing)
        if value is not None and (value != existing or len(members) > 1):
            result["baggage"] = value
    remote = _REMOTE.get()
    if trace_context and remote and not has_trace:
        parent, state = remote
        result["traceparent"] = parent
        if state:
            result["tracestate"] = state
    return result
