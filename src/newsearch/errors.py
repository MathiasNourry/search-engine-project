"""Error taxonomy (DECISIONS §6).

Every failure in a stage is turned into a `StageError` carrying an `error_class` and whether it is
transient (retry with backoff) or permanent (terminal immediately, or feed-summary fallback).
"""

from __future__ import annotations

import random
from dataclasses import dataclass

# Permanent error classes for which the RSS summary may be indexed instead (DECISIONS §1).
FALLBACK_ELIGIBLE = frozenset(
    {"robots_disallow", "http_4xx", "not_html", "too_large", "bad_url", "thin_content", "parse_error"}
)


@dataclass
class StageError(Exception):
    """A failed attempt: `error_class` and `transient` decide between retry and a terminal state."""
    error_class: str
    transient: bool
    detail: str = ""
    http_status: int | None = None
    retry_after_s: float | None = None

    def __str__(self) -> str:
        """Compact `error_class http=status: detail` form, used in logs and `articles.last_error`."""
        status = f" http={self.http_status}" if self.http_status else ""
        return f"{self.error_class}{status}: {self.detail}".strip()


def classify_http_status(status: int, retry_after_s: float | None = None, detail: str = "") -> StageError:
    """Map a non-2xx/304 HTTP status to a StageError."""
    if status == 429:
        return StageError("http_429", True, detail, status, retry_after_s)
    if status >= 500:
        return StageError("http_5xx", True, detail, status, retry_after_s)
    if status == 408:
        return StageError("timeout", True, detail, status, retry_after_s)
    return StageError("http_4xx", False, detail, status)


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After in seconds (only the delta-seconds form; HTTP dates are ignored)."""
    if not value:
        return None
    try:
        return max(0.0, float(value.strip()))
    except ValueError:
        return None


def backoff_delay(attempt: int, base_s: float, cap_s: float, rng: random.Random | None = None) -> float:
    """Exponential backoff with full jitter: uniform(0, min(cap, base * 2^(attempt-1)))."""
    rng = rng or random
    ceiling = min(cap_s, base_s * (2 ** max(0, attempt - 1)))
    return rng.uniform(0, ceiling)


def decide_failure(
    err: StageError,
    attempts_so_far: int,
    *,
    max_attempts: int,
    backoff_base_s: float,
    backoff_cap_s: float,
    rng: random.Random | None = None,
) -> tuple[str, float]:
    """Return (`rejected` | `dead` | `retry`, delay_s) for a failed attempt.

    - permanent error  -> `rejected` (the caller may still apply the feed-summary fallback)
    - transient error and this was attempt number `max_attempts` -> `dead`
    - otherwise -> `retry` after max(backoff with jitter, Retry-After)
    """
    if not err.transient:
        return "rejected", 0.0
    attempt = attempts_so_far + 1
    if attempt >= max_attempts:
        return "dead", 0.0
    delay = backoff_delay(attempt, backoff_base_s, backoff_cap_s, rng)
    if err.retry_after_s is not None:
        delay = max(delay, err.retry_after_s)
    return "retry", delay
