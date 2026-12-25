from typing import Any

try:
    from opentelemetry.context import _SUPPRESS_INSTRUMENTATION_KEY, get_value
    from opentelemetry.trace import get_current_span
except ImportError:
    get_current_span = None
    get_value = None


class _Source(dict[str, Any]):
    observed_ns: int
    trace: tuple[int, int, int] | None = None
    resource: tuple[str, dict] | None = None
    scope: tuple[str, str, str, dict] | None = None
    span_event: bool | None = None
    dropped_attributes = 0


def _current_span():
    return get_current_span().get_span_context() if get_current_span else None


def instrumentation_suppressed() -> bool:
    return get_value is not None and bool(get_value(_SUPPRESS_INSTRUMENTATION_KEY))


def attach_span(origin: _Source, fields: dict[str, str], span) -> None:
    identity = span if span is not None else _current_span()
    if identity and identity.is_valid:
        origin.trace = identity.trace_id, identity.span_id, identity.trace_flags
        if span is not None:
            fields.setdefault("trace_id", f"{identity.trace_id:032x}")
            fields.setdefault("span_id", f"{identity.span_id:016x}")
