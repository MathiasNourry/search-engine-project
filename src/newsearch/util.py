"""Time helpers. Every timestamp in the system is UTC, stored as ISO 8601 with millisecond precision and a `Z` suffix.

A single fixed format keeps lexicographic order equal to chronological order in SQL (`next_attempt_at <= ?`),
and SQLite's date functions (`julianday`) parse it natively.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta


def utcnow() -> datetime:
    return datetime.now(UTC)


def to_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def from_iso(value: str) -> datetime:
    return datetime.fromisoformat(value)


def now_iso() -> str:
    return to_iso(utcnow())


def iso_in(seconds: float, *, now: datetime | None = None) -> str:
    return to_iso((now or utcnow()) + timedelta(seconds=seconds))


def from_struct_time(st: time.struct_time | None) -> str | None:
    """feedparser exposes dates as UTC `struct_time`."""
    if st is None:
        return None
    try:
        return to_iso(datetime(*st[:6], tzinfo=UTC))
    except (TypeError, ValueError):
        return None
