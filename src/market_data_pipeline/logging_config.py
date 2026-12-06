"""Structured JSON logging configuration for pipeline events."""

import json
import logging
from datetime import UTC, datetime

_LOG_FIELDS = (
    "event",
    "input_path",
    "accepted_output_path",
    "rejected_output_path",
    "total_input_records",
    "accepted_records",
    "rejected_records",
    "duplicates",
    "exact_duplicates",
    "conflicting_duplicates",
)


class JsonFormatter(logging.Formatter):
    """Format log records as JSON without serializing arbitrary record extras."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in _LOG_FIELDS:
            if hasattr(record, field):
                payload[field] = getattr(record, field)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_json_logging(level: str = "INFO") -> logging.Logger:
    """Configure the package logger to emit structured JSON to stderr."""
    logger = logging.getLogger("market_data_pipeline")
    numeric_level = getattr(logging, level.upper(), None)
    if not isinstance(numeric_level, int):
        raise ValueError(f"Unsupported log level: {level}")

    logger.setLevel(numeric_level)
    logger.propagate = False
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
    return logger
