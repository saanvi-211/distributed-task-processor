"""Structured logging with contextual fields for observability."""
import logging
import json
import time
from typing import Any

class StructuredLogger:
    def __init__(self, name: str):
        self._logger = logging.getLogger(name)
        self._logger.setLevel(logging.INFO)
        if not self._logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(message)s"))
            self._logger.addHandler(handler)

    def _emit(self, level: str, event: str, **kwargs):
        record = {"ts": time.time(), "level": level, "event": event, **kwargs}
        getattr(self._logger, level)(json.dumps(record))

    def info(self, event: str, **kwargs): self._emit("info", event, **kwargs)
    def error(self, event: str, **kwargs): self._emit("error", event, **kwargs)
    def warning(self, event: str, **kwargs): self._emit("warning", event, **kwargs)
    def debug(self, event: str, **kwargs): self._emit("debug", event, **kwargs)

def get_logger(name: str) -> StructuredLogger:
    return StructuredLogger(name)
