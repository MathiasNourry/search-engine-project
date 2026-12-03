"""Command line interface (DECISIONS §12).

    uv run newsearch ingest   [--config FILE] [--stage S ...] [--db FILE] [--max-wait S]
    uv run newsearch search   "query" [-k 10] [--sort relevance|recency] [--json]
    uv run newsearch stats    [--db FILE]
    uv run newsearch requeue  --status dead|rejected
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from .config import Config, Settings, load_config
from .pipeline import STAGES, run_ingest
from .search import search
from .store import Store
from .util import now_iso

DEFAULT_CONFIG = Path("bench/configs/feeds_20.toml")


def _settings(args: argparse.Namespace) -> Settings:
    """Settings for read commands: from `--config` if given, else defaults, with `--db` applied."""
    base = load_config(args.config).settings if getattr(args, "config", None) else Settings()
    return base.with_overrides(db_path=Path(args.db) if getattr(args, "db", None) else None)


def cmd_ingest(args: argparse.Namespace) -> int:
    """Run the pipeline once and print a short JSON summary; exit 1 if the run did not complete."""
    config = load_config(args.config)
    overrides = {
        "db_path": Path(args.db) if args.db else None,
        "max_wait_s": args.max_wait,
        "raw_dir": Path(args.raw_dir) if args.raw_dir else None,
    }
    config = Config(name=config.name, feeds=config.feeds, settings=config.settings.with_overrides(**overrides),
                    path=config.path)
    summary = asyncio.run(run_ingest(config, stages=args.stage or STAGES, log_level=args.log_level))
    print(json.dumps({"run_id": summary["run_id"], "status": summary["status"], "duration_s": summary["duration_s"],
                      "totals": summary["totals"], "report_files": summary.get("report_files")}, indent=2),
          file=sys.stdout)
    return 0 if summary["status"] == "completed" else 1


def cmd_search(args: argparse.Namespace) -> int:
    """Search the index and print ranked results (text or `--json`)."""
    settings = _settings(args)
    if not Path(settings.db_path).exists():
        print(f"no database at {settings.db_path}: run `newsearch ingest` first", file=sys.stderr)
        return 2
    store = Store(settings.db_path)
    try:
        results = search(store.conn, args.query, settings, k=args.k, sort=args.sort)
    finally:
        store.close()
    if args.json:
        print(json.dumps([r.as_dict() for r in results], indent=2, ensure_ascii=False))
        return 0
    if not results:
        print("No results.")
        return 0
    for i, r in enumerate(results, 1):
        date = (r.published_at or "")[:16].replace("T", " ")
        print(f"{i:>2}. {r.title}\n    {r.source or '?'} · {date} UTC · score {r.score:.2f}\n    {r.link}")
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    """Print the state distribution, index consistency, unhealthy feeds and the last run."""
    settings = _settings(args)
    store = Store(settings.db_path)
    try:
        counts = store.status_counts()
        fts = store.fts_count()
        run = store.last_run()
        feeds = store.conn.execute(
            "SELECT name, last_status, consecutive_failures FROM feeds WHERE consecutive_failures > 0").fetchall()
    finally:
        store.close()
    out = {
        "articles_by_status": counts,
        "fts_documents": fts,
        "index_consistent": fts == counts["indexed"],
        "unhealthy_feeds": [dict(f) for f in feeds],
        "last_run": None if run is None else {k: run[k] for k in ("run_id", "config_name", "status", "started_at", "ended_at")},
    }
    print(json.dumps(out, indent=2))
    return 0


def cmd_requeue(args: argparse.Namespace) -> int:
    """Send `dead` (or `rejected`) articles back into the pipeline."""
    store = Store(_settings(args).db_path)
    try:
        with store.tx():
            n = store.requeue(args.status, now=now_iso())
    finally:
        store.close()
    print(f"requeued {n} article(s) from '{args.status}'")
    return 0


def build_parser() -> argparse.ArgumentParser:
    """argparse definition of the four subcommands."""
    parser = argparse.ArgumentParser(prog="newsearch", description="News ingestion pipeline + BM25 search")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ingest", help="run the pipeline once")
    p.add_argument("--config", default=str(DEFAULT_CONFIG), help="feed config TOML (default: %(default)s)")
    p.add_argument("--stage", action="append", choices=STAGES, help="run only this stage (repeatable)")
    p.add_argument("--db", help="override settings.db_path")
    p.add_argument("--raw-dir", help="override settings.raw_dir")
    p.add_argument("--max-wait", type=float, help="max idle seconds waiting for deferred retries")
    p.add_argument("--log-level", default="INFO")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("search", help="search indexed articles")
    p.add_argument("query")
    p.add_argument("-k", type=int, default=10)
    p.add_argument("--sort", choices=("relevance", "recency"), default="relevance")
    p.add_argument("--json", action="store_true")
    p.add_argument("--db")
    p.add_argument("--config", help="read ranking settings from this config")
    p.set_defaults(func=cmd_search)

    p = sub.add_parser("stats", help="state distribution, index consistency, last run")
    p.add_argument("--db")
    p.add_argument("--config")
    p.set_defaults(func=cmd_stats)

    p = sub.add_parser("requeue", help="give dead or rejected articles another chance")
    p.add_argument("--status", choices=("dead", "rejected"), required=True)
    p.add_argument("--db")
    p.add_argument("--config")
    p.set_defaults(func=cmd_requeue)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point (`newsearch` script); returns the exit code."""
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
