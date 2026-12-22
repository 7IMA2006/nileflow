"""Structured JSON logs: one object per line, no payload or result content."""
from __future__ import annotations

import json
import logging
import sys
import time


class JsonFormatter(logging.Formatter):
    """Render a log record as one JSON line, keeping only allow-listed extras."""

    ALLOWED = {"workflow", "task", "handler", "attempt", "state", "db", "handlers",
               "lease_seconds", "processed", "duration_ms", "event", "error_type"}

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": round(time.time(), 3),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in self.ALLOWED:
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value
        if record.exc_info:
            payload["error_type"] = record.exc_info[0].__name__
        return json.dumps(payload, ensure_ascii=False)


def _logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def worker_logger(pid: int) -> logging.Logger:
    return _logger(f"nileflow.worker.{pid}")


def api_logger() -> logging.Logger:
    return _logger("nileflow.api")
