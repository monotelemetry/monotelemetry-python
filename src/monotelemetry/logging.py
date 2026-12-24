import logging
import os

from ._core import _activate, _delivering, _emit, context

_STANDARD = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}


class _LogBody(dict):
    __slots__ = ()


class LoggingHandler(logging.Handler):
    def __init__(self, level: int | str = logging.NOTSET):
        super().__init__(level)
        try:
            from opentelemetry.trace import get_current_span
        except ImportError:
            self._current_span = None
        else:
            self._current_span = get_current_span

    def emit(self, record: logging.LogRecord) -> None:
        if _delivering.get():
            return
        try:
            body = {k: v for k, v in vars(record).items() if k not in _STANDARD}
            if isinstance(body.get("extra"), dict):
                body = {**body.pop("extra"), **body}
            name = body.pop("event_name", None)
            if not isinstance(name, str) or not name:
                name = "log.record"
            body["message"] = record.getMessage()
            body["levelname"] = record.levelname
            body["levelno"] = record.levelno
            if record.exc_info:
                body["exception"] = logging.Formatter().formatException(record.exc_info)
            elif record.exc_text:
                body["exception"] = record.exc_text
            if record.stack_info:
                body["stack_info"] = record.stack_info
            source = {
                "component": record.name,
                "location": f"{os.path.basename(record.pathname)}:{record.lineno}",
            }
            identity = self._current_span().get_span_context() if self._current_span else None
            timestamp = int(record.created * 1_000_000_000)
            fields = context()
            if identity and identity.is_valid:
                fields.setdefault("trace_id", f"{identity.trace_id:032x}")
                fields.setdefault("span_id", f"{identity.span_id:016x}")
            with _activate(fields):
                _emit(name, _LogBody(body), source, timestamp)
        except (LookupError, OSError, OverflowError, TypeError, ValueError):
            self.handleError(record)
