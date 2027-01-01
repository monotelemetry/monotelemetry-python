"""Capture standard Python logging records with the active emitter."""

import logging

from ._core import Emitter, _current_emitter, _delivering, _emit, _exception, _warn

_STANDARD = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime"}


class LoggingHandler(logging.Handler):
    """Attach to a Python logger to capture records as events. An event_name extra overrides "log"."""

    def __init__(self, level: int | str = logging.NOTSET, *, emitter: Emitter | None = None):
        """Route logs to a fixed emitter or follow the active emitter at capture time.

        >>> import monotelemetry as mtel
        >>> logs = []
        >>> with mtel.Emitter("uploads", sink=logs.append) as app:
        ...     handler = mtel.LoggingHandler(emitter=app)
        ...     handler.close()
        """
        super().__init__(level)
        self._emitter = emitter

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
        emitter = self._emitter if self._emitter is not None else _current_emitter()
        if emitter is None or _delivering.get():
            return
        try:
            fields = {k: v for k, v in vars(record).items() if k not in _STANDARD}
            nested = fields.pop("extra") if isinstance(fields.get("extra"), dict) else {}
            body = {**nested, **fields}
            if "message" not in body:
                body["message"] = record.getMessage()
            body.setdefault("levelname", record.levelname)
            body.setdefault("levelno", record.levelno)
            if record.exc_info and record.exc_info[1] is not None:
                for key, value in _exception(record.exc_info[1], record.exc_info[2]).items():
                    body.setdefault(key, value)
            elif record.exc_text and record.exc_text.strip():
                body.setdefault("exc_text", record.exc_text)
            if record.stack_info:
                body.setdefault("stack_info", record.stack_info)
            name = body.get("event_name")
            if isinstance(name, str) and name:
                del body["event_name"]
            else:
                name = "log"
            source = {
                "component": record.name,
                "code_location": f"{record.filename}:{record.lineno}",
            }
            if record.funcName and not record.funcName.startswith("<"):
                source["function"] = record.funcName
            _emit(emitter, name, body, source, int(record.created * 1_000_000_000))
        except RecursionError:
            raise
        except Exception:
            _warn("LoggingHandler could not capture a log record")
