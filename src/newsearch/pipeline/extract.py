"""Stage `extract`: `fetched` -> `extracted` | `duplicate` (DECISIONS §7, §10).

trafilatura runs in a process pool: it is CPU-bound and must not block the event loop, and a
per-article timeout protects the run against pathological HTML. Input is always the raw layer:
`extract` can be replayed (or re-run with new settings) without touching the network.
"""

from __future__ import annotations

import asyncio
import json
import multiprocessing
import sqlite3
import time
from concurrent.futures import ProcessPoolExecutor

from newsearch.context import RunContext
from newsearch.utils.errors import StageError
from newsearch.monitoring.logs import get_logger
from newsearch.utils.raw import read_raw
from newsearch.pipeline.stages import accept_document, drain, handle_failure
from newsearch.utils.util import now_iso

log = get_logger("extract")


def extract_html(body: bytes, url: str) -> dict[str, str | None]:
    """Worker-side extraction. Returns plain data (exceptions with custom args do not pickle well)."""
    import trafilatura  # imported in the worker process

    try:
        raw = trafilatura.extract(body, url=url, output_format="json", with_metadata=True,
                                  include_comments=False, include_tables=False, favor_precision=True)
    except Exception as exc:  # trafilatura/lxml errors on malformed input
        return {"error": f"{type(exc).__name__}: {exc}"}
    if not raw:
        return {"text": ""}
    data = json.loads(raw)
    return {
        "text": data.get("text") or "",
        "title": data.get("title"),
        "date": data.get("date"),          # YYYY-MM-DD (htmldate) or None
        "canonical": data.get("source"),   # canonical/og:url, falls back to `url`
    }


def _page_date_to_iso(value: str | None) -> str | None:
    """Turn trafilatura's `YYYY-MM-DD` date into the canonical ISO form (midnight UTC)."""
    if not value or len(value) < 10:
        return None
    return f"{value[:10]}T00:00:00.000Z"


async def run_extract(ctx: RunContext) -> None:
    """Drain the `fetched` queue through a spawn process pool, one task per article."""
    workers = max(1, ctx.settings.extract_workers)
    # spawn: same behaviour on Linux and macOS, and never forks a multi-threaded process.
    pool = ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn"))
    sem = asyncio.Semaphore(workers)

    async def process(rows: list[sqlite3.Row]) -> None:
        """Extract one round of claimed rows concurrently (bounded by the pool size)."""
        await asyncio.gather(*(extract_one(ctx, pool, sem, row) for row in rows))

    try:
        await drain(ctx, "fetched", process, limit=ctx.settings.batch_size)
    finally:
        # A worker stuck on pathological HTML cannot be interrupted; do not wait for it.
        pool.shutdown(wait=False, cancel_futures=True)


async def extract_one(ctx: RunContext, pool: ProcessPoolExecutor, sem: asyncio.Semaphore, row: sqlite3.Row) -> None:
    """Read the raw page, extract it in a worker, then deduplicate and store the text (or apply the failure policy)."""
    if ctx.stopping:
        return
    s = ctx.settings
    started_at, t0 = now_iso(), time.perf_counter()

    def failed(err: StageError) -> None:
        """Apply the failure policy to this article with the elapsed time."""
        handle_failure(ctx, stage="extract", row=row, expected="fetched", err=err, started_at=started_at,
                       duration_ms=(time.perf_counter() - t0) * 1000)

    try:
        body = read_raw(s.raw_dir, row["raw_path"])
    except FileNotFoundError:
        # The bronze file is gone: send the article back to be fetched again.
        with ctx.store.tx():
            ctx.store.transition(row["id"], "fetched", "discovered", now=now_iso(), last_error="raw_missing")
            ctx.store.log_attempt(run_id=ctx.run_id, stage="extract", outcome="refetch", started_at=started_at,
                                  article_rowid=row["id"], error_class="raw_missing")
        ctx.after_commit()
        log.warning("extract.raw_missing", extra={"stage": "extract", "article_id": row["article_id"]})
        return

    loop = asyncio.get_running_loop()
    try:
        async with sem:
            t0 = time.perf_counter()  # measure worker time, not time queued behind other articles
            result = await asyncio.wait_for(loop.run_in_executor(pool, extract_html, body, row["source_url"]),
                                            timeout=s.extract_timeout_s)
    except TimeoutError:
        return failed(StageError("extract_timeout", True, f"> {s.extract_timeout_s}s"))
    except Exception as exc:  # broken pool, pickling error...
        log.exception("extract.internal_error", extra={"article_id": row["article_id"]})
        return failed(StageError("internal_error", True, repr(exc)))

    if result.get("error"):
        return failed(StageError("parse_error", False, str(result["error"])))
    text = (result.get("text") or "").strip()
    if len(text) < s.min_text_chars:
        return failed(StageError("thin_content", False, f"{len(text)} chars"))

    with ctx.store.tx():
        status = accept_document(ctx, row, "fetched", title=result.get("title") or row["title"] or "", text=text,
                                 text_source="page", canonical_url=result.get("canonical"),
                                 page_published_at=_page_date_to_iso(result.get("date")))
        ctx.store.log_attempt(run_id=ctx.run_id, stage="extract", outcome="ok" if status == "extracted" else (status or "skipped"),
                              started_at=started_at, duration_ms=(time.perf_counter() - t0) * 1000,
                              article_rowid=row["id"], attempt=row["attempts"] + 1)
    ctx.after_commit()
    log.info(f"extract.{status or 'skipped'}", extra={"stage": "extract", "article_id": row["article_id"],
                                                    "host": row["host"], "chars": len(text)})
