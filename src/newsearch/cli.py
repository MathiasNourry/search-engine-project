"""Command line interface (DECISIONS §12).

    uv run newsearch ingest   [--config TOML] [--stage STAGE ...] [--db FILE] [--raw-dir DIR]
                              [--max-wait SECONDS] [--log-level LEVEL]
    uv run newsearch search   "query" [-k N] [--sort relevance|recency] [--json] [--db FILE] [--config TOML]
    uv run newsearch stats    [--db FILE] [--config TOML]
    uv run newsearch requeue  --status dead|rejected [--db FILE] [--config TOML]

Full reference: README.md, section "CLI reference".
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from newsearch.config import Config, Settings, load_config
from newsearch.pipeline.main import STAGES, run_ingest
from newsearch.search import search
from newsearch.storage.store import Store
from newsearch.utils.util import now_iso

DEFAULT_CONFIG = Path("bench/configs/feeds_20.toml")


def _settings(args: argparse.Namespace) -> Settings:
    """Settings for read commands: from `--config` if given, else defaults, with `--db` applied."""
    base = load_config(args.config).settings if getattr(args, "config", None) else Settings()
    return base.with_overrides(db_path=Path(args.db) if getattr(args, "db", None) else None)


def _existing_db(settings: Settings) -> Path | None:
    """Path of the database if it exists; otherwise print a hint and return None (read commands never create it)."""
    path = Path(settings.db_path)
    if path.exists():
        return path
    print(f"no database at {path}: run `newsearch ingest` first (or pass --db)", file=sys.stderr)
    return None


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
    if _existing_db(settings) is None:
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
    if _existing_db(settings) is None:
        return 2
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
    settings = _settings(args)
    if _existing_db(settings) is None:
        return 2
    store = Store(settings.db_path)
    try:
        with store.tx():
            n = store.requeue(args.status, now=now_iso())
    finally:
        store.close()
    print(f"requeued {n} article(s) from '{args.status}'")
    return 0


def build_parser() -> argparse.ArgumentParser:
    """argparse definition of the four subcommands."""
    parser = argparse.ArgumentParser(
        prog="newsearch",
        description="News ingestion pipeline (RSS -> raw HTML -> text -> SQLite FTS5) and BM25 x recency search.",
        epilog="Run from the repository root: relative paths (configs, data/) are resolved from the current directory.",
    )
    sub = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    db_help = "SQLite database to use (overrides settings.db_path; default: data/newsearch.db)"
    cfg_help = "read settings (db_path, ranking weights...) from this config TOML"

    p = sub.add_parser("ingest", help="run the pipeline once (all stages, or those given with --stage)",
                       description="Run discover -> fetch -> extract -> index once, then write the run report.")
    p.add_argument("--config", default=str(DEFAULT_CONFIG), metavar="TOML",
                   help="feed list + settings overrides (default: %(default)s)")
    p.add_argument("--stage", action="append", choices=STAGES, metavar="STAGE",
                   help="run only this stage; repeatable; stages always run in pipeline order "
                        "(choices: discover, fetch, extract, index)")
    p.add_argument("--db", metavar="FILE", help=db_help)
    p.add_argument("--raw-dir", metavar="DIR", help="raw HTML directory (overrides settings.raw_dir; default: data/raw)")
    p.add_argument("--max-wait", type=float, metavar="SECONDS",
                   help="max idle time spent waiting for deferred retries (overrides settings.max_wait_s; default: 60)")
    p.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"),
                   help="JSON log verbosity on stderr and in data/logs/ (default: %(default)s)")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("search", help="search indexed articles", description="Ranked full-text search.")
    p.add_argument("query", help="free text; every word must match (falls back to any word if nothing matches)")
    p.add_argument("-k", type=int, default=10, metavar="N", help="number of results (default: %(default)s)")
    p.add_argument("--sort", choices=("relevance", "recency"), default="relevance",
                   help="relevance = BM25 x recency decay; recency = newest first (default: %(default)s)")
    p.add_argument("--json", action="store_true", help="print results as JSON (with score breakdown)")
    p.add_argument("--db", metavar="FILE", help=db_help)
    p.add_argument("--config", metavar="TOML", help=cfg_help)
    p.set_defaults(func=cmd_search)

    p = sub.add_parser("stats", help="state distribution, index consistency, unhealthy feeds, last run",
                       description="Print a JSON health snapshot of the database.")
    p.add_argument("--db", metavar="FILE", help=db_help)
    p.add_argument("--config", metavar="TOML", help=cfg_help)
    p.set_defaults(func=cmd_stats)

    p = sub.add_parser("requeue", help="give dead or rejected articles another chance",
                       description="dead -> back to the stage they died in; rejected -> back to discovered.")
    p.add_argument("--status", choices=("dead", "rejected"), required=True, help="which terminal state to requeue")
    p.add_argument("--db", metavar="FILE", help=db_help)
    p.add_argument("--config", metavar="TOML", help=cfg_help)
    p.set_defaults(func=cmd_requeue)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point (`newsearch` script); returns the exit code."""
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
