import re
from collections.abc import Iterable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import cast
from urllib.parse import quote, unquote

from ._core import Event, Sink, _activate, _Bindings, _bindings, _Wrapper
from ._otel import _current_span, _Source

_Headers = Mapping[str, str] | Iterable[tuple[str, str]]
_RESERVED = {"trace_id", "span_id", "trace_flags", "traceId", "spanId", "traceFlags"}
_VALID_KEY = re.compile(r"[a-zA-Z0-9!#$%&'*+.^_`|~-]+")
_INVALID_VALUE = re.compile(r'[^\x21-\x7e]|["\\,;]|%(?![a-fA-F0-9]{2})')
_PARENT = re.compile(r"[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(?:-[!-~]+)?")
_STATE_KEY = re.compile(
    r"[a-z][a-z0-9_*/-]{0,255}|[a-z0-9][a-z0-9_*/-]{0,240}@[a-z][a-z0-9_*/-]{0,13}"
)
_REMOTE: ContextVar[tuple[str, str] | None] = ContextVar("monotelemetry.remote", default=None)


def _header_items(headers: _Headers) -> Iterable[tuple[str, str]]:
    if isinstance(headers, Mapping):
        return cast(Mapping[str, str], headers).items()
    return headers


def _valid_key(key: str) -> bool:
    return bool(
        _VALID_KEY.fullmatch(key)
        and key not in _RESERVED
        and key.lower() not in ("traceparent", "tracestate")
    )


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
def _bind(bindings: _Bindings, remote: tuple[str, str] | None):
    token = _REMOTE.set(remote)
    try:
        with _activate(*bindings):
            yield
    finally:
        _REMOTE.reset(token)


class Propagation:
    def __init__(self, *, trace_context: bool = True):
        if not isinstance(trace_context, bool):
            raise TypeError("trace_context must be a bool")
        self._trace = trace_context

    @staticmethod
    def _baggage(existing: str) -> str:
        values, properties = _bindings()
        size = len(existing.encode("utf-8", errors="replace"))
        if size >= 8192:
            return existing
        members = existing.split(",") if existing else []
        used = {member.partition("=")[0].strip() for member in members}
        additional = []
        for key in sorted(values.keys() - used):
            value = values[key]
            if not _valid_key(key) or len(value) > 8192:
                continue
            try:
                member = f"{key}={quote(value, safe='')}" + properties.get(key, "")
            except UnicodeEncodeError:
                continue
            length = len(member) + int(size > 0)
            if size + length > 8192 or len(members) + len(additional) >= 64:
                continue
            additional.append(member)
            size += length
        return ",".join(([existing] if existing else []) + additional)

    @staticmethod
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
                if not sep or not _valid_key(key) or _INVALID_VALUE.search(value):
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

    def _incoming(self, headers: Iterable[tuple[str, str | bytes]]):
        baggage, parents, states = [], [], []
        for key, value in headers:
            if not isinstance(value, str):
                continue
            key = key.lower()
            if key == "baggage":
                baggage.append(value)
            elif key == "traceparent":
                parents.append(value.strip(" \t"))
            elif key == "tracestate":
                states.append(value)
        values, properties = self._decode(baggage)
        local = _bindings()
        for key in local.values:
            properties.pop(key, None)
        values.update(local.values)
        properties.update(local.metadata)
        fields = _Bindings(values, properties)
        if not self._trace or len(parents) != 1:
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

    def receive(self, headers: _Headers):
        return _bind(*self._incoming(_header_items(headers)))

    def inject_headers(self, headers: _Headers = ()) -> dict[str, str]:
        baggage = []
        has_trace = False
        for key, value in _header_items(headers):
            if key.lower() == "baggage" and isinstance(value, str):
                baggage.append(value)
            if key.lower() in ("traceparent", "tracestate"):
                has_trace = True
        existing = ",".join(baggage)
        value = self._baggage(existing)
        result = {"baggage": value} if value != existing else {}
        remote = _REMOTE.get()
        if self._trace and remote and not has_trace:
            active = _current_span()
            if not active or not active.is_valid:
                parent, state = remote
                result["traceparent"] = parent
                if state:
                    result["tracestate"] = state
        return result


class TraceIdSink(_Wrapper):
    def _deliver(self, sink: Sink, event: Event) -> None:
        fields = event["context"]
        if "trace_id" not in fields:
            source = event["source"]
            if isinstance(source, _Source) and source.trace:
                trace_id = f"{source.trace[0]:032x}"
            elif remote := _REMOTE.get():
                trace_id = remote[0][3:35]
            else:
                return sink(event)
            event = Event(
                time=event["time"],
                name=event["name"],
                body=event["body"],
                source=event["source"],
                context={**fields, "trace_id": trace_id},
            )
        sink(event)
