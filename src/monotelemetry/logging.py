import logging
import os

from ._core import _current_emitter, _current_span, _delivering, _emit

_STANDARD = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}


class _LogBody(dict):
    pathname: str
    function: str | None
    has_exception: bool


class LoggingHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        emitter = _current_emitter()
        if emitter is None or _delivering.get():
            return
        try:
            body = _LogBody((k, v) for k, v in vars(record).items() if k not in _STANDARD)
            if isinstance(body.get("extra"), dict):
                for key, value in body.pop("extra").items():
                    body.setdefault(key, value)
            body.pathname = record.pathname
            body.function = record.funcName
            body.has_exception = bool(record.exc_info and record.exc_info[1] is not None)
            name = body.get("event_name")
            if not isinstance(name, str) or not name:
                name = "log"
            body["message"] = record.getMessage()
            body["levelname"] = record.levelname
            body["levelno"] = record.levelno
            if record.exc_info and record.exc_info[1] is not None:
                exc = record.exc_info[1]
                cls = type(exc)
                body["exc_type"] = (
                    cls.__qualname__
                    if cls.__module__ == "builtins"
                    else f"{cls.__module__}.{cls.__qualname__}"
                )
                body["exc_message"] = str(exc)
                body["exception"] = logging.Formatter().formatException(record.exc_info)
            elif record.exc_text:
                body["exception"] = record.exc_text
            if record.stack_info:
                body["stack_info"] = record.stack_info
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
