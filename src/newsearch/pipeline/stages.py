"""Building blocks shared by the stages: the queue drain loop, the failure policy, and
`accept_document` (deduplication + silver-layer write), used by both extraction and the
feed-summary fallback.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
import sqlite3
import unicodedata
from collections.abc import Awaitable, Callable

from newsearch.context import RunContext
from newsearch.utils.errors import FALLBACK_ELIGIBLE, StageError, decide_failure
from newsearch.monitoring.logs import get_logger
from newsearch.utils.urls import normalize_url
from newsearch.utils.util import from_iso, iso_in, now_iso, utcnow

log = get_logger("stages")

_WS = re.compile(r"\s+")


# ---------------------------------------------------------------------------- text helpers
def normalize_text(text: str) -> str:
    """Form used for the content hash: NFKC, lowercase, collapsed whitespace."""
    return _WS.sub(" ", unicodedata.normalize("NFKC", text)).strip().lower()


def content_hash(text: str) -> str:
    """sha256 of the normalized text: the exact-duplicate key."""
    return hashlib.sha256(normalize_text(text).encode("utf-8")).hexdigest()


def word_count(text: str) -> int:
    """Number of whitespace-separated words."""
    return len(text.split())


# ---------------------------------------------------------------------------- drain loop
async def drain(
    ctx: RunContext,
    status: str,
    process: Callable[[list[sqlite3.Row]], Awaitable[None]],
    *,
    limit: int,
    exclude_hosts: Callable[[], frozenset[str]] = frozenset,
) -> None:
    """Process every due row of `status`, round after round.

    When nothing is due but retries are scheduled, wait for them as long as the total idle time
    stays under `max_wait_s`; whatever is still deferred is left for the next run.
    """
    waited = 0.0
    while not ctx.stopping:
        excluded = exclude_hosts()
        rows = ctx.store.claim(status, now=now_iso(), limit=limit, exclude_hosts=excluded)
        if rows:
            await process(rows)
            continue
        due = ctx.store.next_due(status, exclude_hosts=excluded)
        if due is None:
            return
        wait = max(0.05, (from_iso(due) - utcnow()).total_seconds())
        if waited + wait > ctx.settings.max_wait_s:
            log.info("drain.deferred", extra={"stage_input": status, "next_due": due})
            return
        await asyncio.sleep(wait)
        waited += wait


# ---------------------------------------------------------------------------- documents
def accept_document(
    ctx: RunContext,
    row: sqlite3.Row,
    expected: str,
    *,
    title: str,
    text: str,
    text_source: str,
    canonical_url: str | None = None,
    page_published_at: str | None = None,
) -> str:
    """Deduplicate, then write the document and move the row to `extracted` (or `duplicate`).

    Returns the new status, or "" if the guarded transition found the row already moved.
    Must be called inside a transaction (it is atomic with the caller's attempt log).
    """
    store = ctx.store
    now = now_iso()
    h = content_hash(text)
    canonical: str | None = None
    if canonical_url:
        try:
            canonical = normalize_url(canonical_url)
        except ValueError:
            canonical = None

    # Level 2: canonical URL points to another article we already have.
    if canonical and canonical != row["url"]:
        original = store.find_original_by_canonical(canonical, exclude_id=row["id"])
        if original is not None:
            ok = store.transition(row["id"], expected, "duplicate", now=now, canonical_url=canonical,
                                  content_hash=h, dup_of=original["article_id"], extracted_at=now)
            ctx.counters["dedup.canonical"] += ok
            return "duplicate" if ok else ""

    # Level 3: same normalized text as another article.
    original = store.find_original_by_content_hash(h, exclude_id=row["id"])
    if original is not None:
        ok = store.transition(row["id"], expected, "duplicate", now=now, canonical_url=canonical,
                              content_hash=h, dup_of=original["article_id"], extracted_at=now)
        ctx.counters["dedup.content"] += ok
        return "duplicate" if ok else ""

    # published_at precedence (DECISIONS §9): RSS > page metadata > fetched_at.
    published = {}
    if not row["published_at"]:
        if page_published_at:
            published = {"published_at": page_published_at, "published_at_source": "page"}
        else:
            published = {"published_at": row["fetched_at"] or now, "published_at_source": "fetched_at"}

    final_title = (title or row["title"] or "").strip() or "(untitled)"
    store.put_document(row["id"], title=final_title, body=text)
    ok = store.transition(row["id"], expected, "extracted", now=now, title=final_title, canonical_url=canonical,
                          content_hash=h, word_count=word_count(text), text_source=text_source,
                          extracted_at=now, last_error=None, **published)
    return "extracted" if ok else ""


def usable_summary(ctx: RunContext, row: sqlite3.Row) -> str | None:
    """The article's RSS summary if long enough to be indexed instead of the page, else None."""
    summary = (row["feed_summary"] or "").strip()
    return summary if len(summary) >= ctx.settings.min_text_chars else None


# ---------------------------------------------------------------------------- failures
def handle_failure(
    ctx: RunContext,
    *,
    stage: str,
    row: sqlite3.Row,
    expected: str,
    err: StageError,
    started_at: str,
    duration_ms: float,
) -> str:
    """Apply the retry policy (DECISIONS §6) to a failed attempt. Returns the logged outcome."""
    s = ctx.settings
    decision, delay = decide_failure(err, row["attempts"], max_attempts=s.max_attempts,
                                     backoff_base_s=s.backoff_base_s, backoff_cap_s=s.backoff_cap_s, rng=ctx.rng)
    store = ctx.store
    now = now_iso()
    outcome = decision
    with store.tx():
        if decision == "rejected":
            summary = usable_summary(ctx, row) if err.error_class in FALLBACK_ELIGIBLE else None
            if summary is not None:
                status = accept_document(ctx, row, expected, title=row["title"] or "", text=summary,
                                         text_source="feed_summary")
                outcome = "fallback" if status == "extracted" else (status or "skipped")
            else:
                store.transition(row["id"], expected, "rejected", now=now, reject_reason=err.error_class,
                                 last_error=str(err), http_status=err.http_status)
        elif decision == "dead":
            store.mark_dead(row["id"], expected, error=str(err), now=now, http_status=err.http_status)
        else:
            store.schedule_retry(row["id"], expected, error=str(err), next_attempt_at=iso_in(delay),
                                 http_status=err.http_status)
        store.log_attempt(run_id=ctx.run_id, stage=stage, outcome=outcome, started_at=started_at,
                          duration_ms=duration_ms, article_rowid=row["id"],
                          attempt=row["attempts"] + 1, error_class=err.error_class, http_status=err.http_status)
    ctx.after_commit()
    level = log.info if decision == "retry" else log.warning
    level(f"{stage}.{outcome}", extra={"stage": stage, "article_id": row["article_id"], "host": row["host"],
                                       "error_class": err.error_class, "error": str(err),
                                       "attempt": row["attempts"] + 1, "retry_in_s": round(delay, 2)})
    return outcome
