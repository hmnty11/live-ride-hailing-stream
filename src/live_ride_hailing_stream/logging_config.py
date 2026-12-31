import json
import logging
from datetime import UTC, datetime


class JsonFormatter(logging.Formatter):
    _STANDARD_ATTRIBUTE = frozenset(logging.makeLogRecord({}).__dict__) | {
        "message",
        "asctime",
    }

    # core field
    _PROTECTED_FIELD = frozenset(
        {"timestamp", "level", "logger", "message", "exception", "stack_info"}
    )

    _BLOCKED_KEYS = _PROTECTED_FIELD | _STANDARD_ATTRIBUTE

    def format(self, record: logging.LogRecord) -> str:
        field = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        if isinstance(record.exc_info, tuple) and any(record.exc_info):
            field["exception"] = self.formatException(record.exc_info)

        if record.stack_info:
            field["stack_info"] = self.formatStack(record.stack_info)

        # loop record.__dict__
        for key, value in record.__dict__.items():
            if key in self._BLOCKED_KEYS:
                continue
            field[key] = value

        output = json.dumps(field, default=str, ensure_ascii=False)

        return output
