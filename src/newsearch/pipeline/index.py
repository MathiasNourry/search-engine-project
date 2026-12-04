"""Stage `index`: `extracted` -> `indexed` + FTS5 insert, in one transaction (DECISIONS §8)."""

from __future__ import annotations

import sqlite3
import time

from newsearch.context import RunContext
from newsearch.utils.errors import StageError
from newsearch.monitoring.logs import get_logger
from newsearch.pipeline.stages import drain, handle_failure
from newsearch.utils.util import now_iso

log = get_logger("index")


async def run_index(ctx: RunContext) -> None:
    """Drain the `extracted` queue into the FTS index."""
    async def process(rows: list[sqlite3.Row]) -> None:
        """Index one round of claimed rows, stopping early if the run is stopping."""
        for row in rows:
            if ctx.stopping:
                return
            index_one(ctx, row)

    await drain(ctx, "extracted", process, limit=ctx.settings.batch_size)


def index_one(ctx: RunContext, row: sqlite3.Row) -> None:
    """Index one article and log the attempt in the same transaction."""
    started_at, t0 = now_iso(), time.perf_counter()
    try:
        with ctx.store.tx():
            moved = ctx.store.index_article(row["id"], now=now_iso())
            ctx.store.log_attempt(run_id=ctx.run_id, stage="index", outcome="ok" if moved else "skipped",
                                  started_at=started_at, duration_ms=(time.perf_counter() - t0) * 1000,
                                  article_rowid=row["id"], attempt=row["attempts"] + 1)
    except Exception as exc:
        log.exception("index.internal_error", extra={"article_id": row["article_id"]})
        handle_failure(ctx, stage="index", row=row, expected="extracted",
                       err=StageError("internal_error", True, repr(exc)), started_at=started_at,
                       duration_ms=(time.perf_counter() - t0) * 1000)
        return
    ctx.after_commit()
