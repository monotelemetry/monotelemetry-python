"""Correlate events with incoming W3C Trace Context without creating spans."""

import re
from contextvars import ContextVar

from ._core import Event, Sink, _Wrapper

__all__ = ["TraceIdSink"]

_PARENT = re.compile(r"[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}(?:-[!-~]+)?")
_STATE_KEY = re.compile(
    r"[a-z][a-z0-9_*/-]{0,255}|[a-z0-9][a-z0-9_*/-]{0,240}@[a-z][a-z0-9_*/-]{0,13}"
)
_REMOTE: ContextVar[tuple[str, str] | None] = ContextVar("monotelemetry.remote", default=None)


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


def _span_record(event: Event) -> bool:
    body = event["body"]
    return (
        event["name"] == "span"
        and isinstance(body.get("span_name"), str)
        and isinstance(body.get("kind"), str)
    )


class TraceIdSink(_Wrapper):
    """Copy the incoming W3C trace ID to ordinary events missing both trace_id and span_id.

    >>> import monotelemetry as mtel
    >>> from monotelemetry.tracecontext import TraceIdSink
    >>> events = []
    >>> parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    >>> with mtel.receive({"traceparent": parent}):
    ...     with mtel.Emitter(sink=TraceIdSink(events.append)) as app:
    ...         app.event("file.indexed")
    >>> events[0]["context"]["trace_id"]
    '4bf92f3577b34da6a3ce929d0e0e4736'
    """

    def _deliver(self, sink: Sink, event: Event) -> None:
        remote = _REMOTE.get()
        fields = event["context"]
        if (
            remote
            and "trace_id" not in fields
            and "span_id" not in fields
            and not _span_record(event)
        ):
            event = {**event, "context": {**fields, "trace_id": remote[0][3:35]}}
        sink(event)


def _parse(parents: list[str], states: list[str]) -> tuple[str, str] | None:
    if len(parents) != 1:
        return None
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
        return None
    state = ",".join(states)
    return (parent, state if _valid_state(state) else "")
