"""Run orchestration: discover -> fetch -> extract -> index, with run bookkeeping and graceful stop."""

from __future__ import annotations

import asyncio
import secrets
import signal
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from newsearch.config import Config
from newsearch.context import RunContext
from newsearch.pipeline.discover import run_discover
from newsearch.pipeline.extract import run_extract
from newsearch.pipeline.fetch import run_fetch
from newsearch.utils.http import PoliteClient
from newsearch.pipeline.index import run_index
from newsearch.monitoring.logs import get_logger, run_id_var, setup_logging
from newsearch.monitoring.metrics import build_summary, write_report
from newsearch.storage.lock import exclusive
from newsearch.storage.store import Store
from newsearch.utils.util import now_iso

log = get_logger("pipeline")

STAGES = ("discover", "fetch", "extract", "index")


def new_run_id() -> str:
    """Sortable run id: UTC timestamp plus 4 random hex characters."""
    return f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{secrets.token_hex(2)}"


async def run_ingest(config: Config, *, stages: Iterable[str] = STAGES, log_level: str = "INFO",
                     write_files: bool = True) -> dict[str, Any]:
    """One pipeline run, holding the database lock. Returns the run summary (also stored in `runs` and in `results_dir`).

    Raises `DatabaseBusy` if another ingest is already running on the same database.
    """
    with exclusive(config.settings.db_path):
        return await _run_ingest_locked(config, stages=stages, log_level=log_level, write_files=write_files)


async def _run_ingest_locked(config: Config, *, stages: Iterable[str], log_level: str,
                             write_files: bool) -> dict[str, Any]:
    """Body of `run_ingest`, executed while the database lock is held."""
    settings = config.settings
    selected = [s for s in STAGES if s in set(stages)]
    run_id = new_run_id()
    setup_logging(log_level, settings.log_dir / f"{run_id}.jsonl" if write_files else None)
    token = run_id_var.set(run_id)

    store = Store(settings.db_path)
    ctx = RunContext(store=store, settings=settings, run_id=run_id)
    started_at = now_iso()
    with store.tx():
        store.start_run(run_id, config.name, now=started_at)
    log.info("run.start", extra={"config": config.name, "stages": selected, "db": str(settings.db_path)})

    client: PoliteClient | None = None
    loop = asyncio.get_running_loop()

    def request_stop() -> None:
        """Signal handler: stop claiming new work and let in-flight items finish."""
        if not ctx.stopping:
            log.warning("run.stopping", extra={"reason": "signal"})
        ctx.stopping = True
        if client is not None:
            client.stopping = True
        for sig in (signal.SIGINT, signal.SIGTERM):  # a second signal falls back to the default behaviour
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):
                pass

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_stop)
        except (NotImplementedError, RuntimeError):  # Windows / non-main thread
            pass

    stage_seconds: dict[str, float] = {}
    host_stats: dict[str, dict[str, Any]] = {}
    status = "failed"
    try:
        if {"discover", "fetch"} & set(selected):
            async with PoliteClient(settings) as client:
                if "discover" in selected and not ctx.stopping:
                    t0 = time.perf_counter()
                    await run_discover(ctx, client, config.feeds)
                    stage_seconds["discover"] = time.perf_counter() - t0
                if "fetch" in selected and not ctx.stopping:
                    t0 = time.perf_counter()
                    await run_fetch(ctx, client)
                    stage_seconds["fetch"] = time.perf_counter() - t0
                host_stats = client.host_stats()
        if "extract" in selected and not ctx.stopping:
            t0 = time.perf_counter()
            await run_extract(ctx)
            stage_seconds["extract"] = time.perf_counter() - t0
        if "index" in selected and not ctx.stopping:
            t0 = time.perf_counter()
            await run_index(ctx)
            stage_seconds["index"] = time.perf_counter() - t0
        status = "interrupted" if ctx.stopping else "completed"
    finally:
        ended_at = now_iso()
        summary = build_summary(ctx, config_name=config.name, started_at=started_at, ended_at=ended_at,
                                status=status, stage_seconds=stage_seconds, host_stats=host_stats)
        with store.tx():
            store.finish_run(run_id, status=status, summary=summary, now=ended_at)
        if write_files:
            json_path, md_path = write_report(summary, Path(settings.results_dir))
            summary["report_files"] = [str(json_path), str(md_path)]
        log.info("run.end", extra={"status": status, "duration_s": summary["duration_s"],
                                   "totals": summary["totals"]["by_status"]})
        store.close()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):
                pass
        run_id_var.reset(token)
    return summary
