"""Stage `fetch`: `discovered` -> `fetched` (raw HTML written to the raw layer) (DECISIONS §3, §5).

Each round claims every due article and fetches them concurrently; per-host lanes in the client
enforce politeness, so hosts progress in parallel. Articles of paused hosts are not claimed.
"""

from __future__ import annotations

import asyncio
import sqlite3
import time

from newsearch.context import RunContext
from newsearch.utils.errors import StageError
from newsearch.utils.http import PoliteClient, Skipped
from newsearch.monitoring.logs import get_logger
from newsearch.utils.raw import write_raw
from newsearch.pipeline.stages import drain, handle_failure
from newsearch.utils.util import now_iso

log = get_logger("fetch")

FETCH_ROUND_LIMIT = 5000


async def run_fetch(ctx: RunContext, client: PoliteClient) -> None:
    """Drain the `discovered` queue: fetch every due article, round after round, skipping paused hosts."""
    async def process(rows: list[sqlite3.Row]) -> None:
        """Fetch one round of claimed rows concurrently."""
        await asyncio.gather(*(fetch_one(ctx, client, row) for row in rows))

    await drain(ctx, "discovered", process, limit=FETCH_ROUND_LIMIT, exclude_hosts=lambda: client.paused_hosts)


async def fetch_one(ctx: RunContext, client: PoliteClient, row: sqlite3.Row) -> None:
    """Fetch one article, write the raw layer, then commit `discovered -> fetched` (or apply the failure policy)."""
    started_at, t0 = now_iso(), time.perf_counter()
    try:
        res = await client.get(row["source_url"], html_only=True)
        rel, nbytes = write_raw(ctx.settings.raw_dir, row["article_id"], res.body)
    except Skipped:
        return  # host paused or run stopping: untouched, no attempt counted
    except StageError as err:
        handle_failure(ctx, stage="fetch", row=row, expected="discovered", err=err, started_at=started_at,
                       duration_ms=(time.perf_counter() - t0) * 1000)
        return
    except Exception as exc:  # a bug must not take the whole run down: isolate it on this item
        log.exception("fetch.internal_error", extra={"article_id": row["article_id"]})
        handle_failure(ctx, stage="fetch", row=row, expected="discovered",
                       err=StageError("internal_error", True, repr(exc)), started_at=started_at,
                       duration_ms=(time.perf_counter() - t0) * 1000)
        return

    duration_ms = res.elapsed_ms  # request time only (excludes waiting for the host lane)
    now = now_iso()
    with ctx.store.tx():
        moved = ctx.store.transition(row["id"], "discovered", "fetched", now=now, fetched_at=now, raw_path=rel,
                                     raw_bytes=nbytes, http_status=res.status, last_error=None)
        ctx.store.log_attempt(run_id=ctx.run_id, stage="fetch", outcome="ok" if moved else "skipped",
                              started_at=started_at, duration_ms=duration_ms, article_rowid=row["id"],
                              attempt=row["attempts"] + 1, http_status=res.status, nbytes=len(res.body))
    ctx.after_commit()
    log.info("fetch.ok", extra={"stage": "fetch", "article_id": row["article_id"], "host": row["host"],
                                "duration_ms": round(duration_ms, 1), "bytes": len(res.body)})
