"""Structured JSON logging (DECISIONS §11).

One JSON object per line. Every line carries the current `run_id` (context variable) and any
`extra=` fields passed by the caller (`stage`, `article_id`, `host`, `duration_ms`, ...).
"""

from __future__ import annotations

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path

run_id_var: ContextVar[str | None] = ContextVar("run_id", default=None)

_RESERVED = set(vars(logging.LogRecord("", 0, "", 0, "", None, None))) | {"message", "asctime", "taskName"}


class JsonFormatter(logging.Formatter):
    """Format a log record as one JSON object: timestamp, level, event, run_id and `extra` fields."""

    def format(self, record: logging.LogRecord) -> str:
        """Serialize the record, adding the current run_id and the caller's `extra` fields."""
        payload: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
        }
        run_id = run_id_var.get()
        if run_id:
            payload["run_id"] = run_id
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


def setup_logging(level: str = "INFO", log_file: Path | None = None) -> None:
    """Configure the `newsearch` logger: JSON to stderr, and to `log_file` if given."""
    root = logging.getLogger("newsearch")
    root.setLevel(level.upper())
    root.propagate = False
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()

    formatter = JsonFormatter()
    stderr = logging.StreamHandler(sys.stderr)
    stderr.setFormatter(formatter)
    root.addHandler(stderr)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(log_file, encoding="utf-8")
        fh.setFormatter(formatter)
        root.addHandler(fh)


def get_logger(name: str) -> logging.Logger:
    """Child logger of the `newsearch` hierarchy (inherits the JSON handlers)."""
    return logging.getLogger(f"newsearch.{name}")
