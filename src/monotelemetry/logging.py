"""Capture standard Python logging records with the active emitter."""

import logging
import os

from ._core import _current_emitter, _exception, _warn

_STANDARD = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}


class _LogBody(dict):
    pathname: str
    function: str | None
    overrides: dict
    generated: set[str]


class LoggingHandler(logging.Handler):
    """Attach to a Python logger to capture records as events. An event_name extra overrides "log"."""

    def emit(self, record: logging.LogRecord) -> None:
        """Record the message, level and extra attributes when an emitter is active.

        >>> import monotelemetry as mtel
        >>> events = []
        >>> import logging
        >>> logger = logging.Logger("uploads")
        >>> logger.addHandler(mtel.LoggingHandler())
        >>> with mtel.init("uploads", sink=events.append):
        ...     logger.info("Indexed", extra={"event_name": "file.indexed"})
        >>> events[0]["name"]
        'file.indexed'
        """
        from .opentelemetry._context import _capture, _CapturedSource, _current_span, _suppressed

        emitter = _current_emitter()
        if emitter is None or _suppressed():
            return
        try:
            body = _LogBody(
                message=record.getMessage(), levelname=record.levelname, levelno=record.levelno
            )
            body.pathname = "" if "code_location" in emitter._source else record.pathname
            body.function = record.funcName
            if record.exc_info and record.exc_info[1] is not None:
                body.update(_exception(record.exc_info[1], record.exc_info[2]))
            elif record.exc_text and record.exc_text.strip():
                body["exc_text"] = record.exc_text
            if record.stack_info:
                body["stack_info"] = record.stack_info
            fields = {k: v for k, v in vars(record).items() if k not in _STANDARD}
            nested = fields.pop("extra") if isinstance(fields.get("extra"), dict) else {}
            fields = {**nested, **fields}
            body.generated = body.keys() - fields.keys()
            body.overrides = {key: body[key] for key in body if key in fields}
            body.update(fields)
            name = body.get("event_name")
            if isinstance(name, str) and name:
                del body["event_name"]
            else:
                name = "log"
            source = _CapturedSource(
                {
                    "component": record.name,
                    "code_location": f"{os.path.basename(record.pathname)}:{record.lineno}",
                }
            )
            _capture(
                emitter,
                name,
                body,
                source,
                int(record.created * 1_000_000_000),
                span=_current_span(),
            )
        except RecursionError:
            raise
        except Exception:
            _warn("LoggingHandler could not capture a log record")
