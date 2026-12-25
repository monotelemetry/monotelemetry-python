import logging
import os

from ._core import _current_emitter, _emit, _suppressed
from ._otel import _current_span

_STANDARD = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}


class _LogBody(dict):
    pathname: str
    function: str | None
    has_exception: bool


class LoggingHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        emitter = _current_emitter()
        if emitter is None or _suppressed():
            return
        try:
            body = _LogBody(
                message=record.getMessage(), levelname=record.levelname, levelno=record.levelno
            )
            body.pathname = record.pathname
            body.function = record.funcName
            body.has_exception = bool(record.exc_info and record.exc_info[1] is not None)
            if record.exc_info and record.exc_info[1] is not None:
                exc = record.exc_info[1]
                cls = type(exc)
                body["exc_type"] = (
                    cls.__qualname__
                    if cls.__module__ == "builtins"
                    else f"{cls.__module__}.{cls.__qualname__}"
                )
                body["exc_message"] = str(exc)
                body["exc_text"] = logging.Formatter().formatException(record.exc_info)
            elif record.exc_text and record.exc_text.strip():
                body["exc_text"] = record.exc_text
            if record.stack_info:
                body["stack_info"] = record.stack_info
            fields = {k: v for k, v in vars(record).items() if k not in _STANDARD}
            nested = fields.pop("extra") if isinstance(fields.get("extra"), dict) else {}
            conflicts = {}
            for key, value in fields.items():
                if key in body:
                    conflicts[key] = value
                else:
                    body[key] = value
            for key, value in nested.items():
                if key in body or key in {"extra", "stack_info", "exc_text"}:
                    conflicts[key] = value
                else:
                    body[key] = value
            if conflicts:
                if "extra" in body:
                    conflicts["extra"] = body["extra"]
                body["extra"] = conflicts
            name = body.get("event_name")
            if isinstance(name, str) and name:
                del body["event_name"]
            else:
                name = "log"
            source = {
                "component": record.name,
                "location": f"{os.path.basename(record.pathname)}:{record.lineno}",
            }
            _emit(
                emitter,
                name,
                body,
                source,
                int(record.created * 1_000_000_000),
                span=_current_span(),
            )
        except (LookupError, OSError, OverflowError, TypeError, ValueError):
            self.handleError(record)
