"""Command line interface (DECISIONS §12).

    uv run newsearch ingest   [--config TOML] [--stage STAGE ...] [--db FILE] [--raw-dir DIR]
                              [--max-wait SECONDS] [--log-level LEVEL]
    uv run newsearch search   "query" [-k N] [--sort relevance|recency] [--json] [--db FILE] [--config TOML]
    uv run newsearch stats    [--db FILE] [--config TOML]
    uv run newsearch requeue  --status dead|rejected [--db FILE] [--config TOML]
    uv run newsearch reset    [--with-raw] [-y] [--db FILE] [--raw-dir DIR] [--config TOML]
    uv run newsearch bench    --synthetic xN [xN ...] [--skip-extract] [--seed-db FILE] [--max-seed N] [--keep] ...

Full reference: README.md, section "CLI reference".
"""

from __future__ import annotations

import argparse
import asyncio
import json
import shutil
import sys
from pathlib import Path

from newsearch.benchmark.synthetic import parse_factor, run_synthetic_bench
from newsearch.config import Config, Settings, load_config
from newsearch.pipeline.main import STAGES, run_ingest
from newsearch.search import search
from newsearch.storage.lock import DatabaseBusy, exclusive, lock_path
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
    try:
        summary = asyncio.run(run_ingest(config, stages=args.stage or STAGES, log_level=args.log_level))
    except DatabaseBusy:
        print(f"another ingest is already running on {config.settings.db_path}", file=sys.stderr)
        return 1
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


def cmd_reset(args: argparse.Namespace) -> int:
    """Delete the database (+ WAL/SHM/lock files) and, with --with-raw, the raw layer."""
    settings = _settings(args).with_overrides(raw_dir=Path(args.raw_dir) if args.raw_dir else None)
    db = Path(settings.db_path)
    db_files = [p for p in (db, Path(f"{db}-wal"), Path(f"{db}-shm")) if p.exists()]
    raw = Path(settings.raw_dir)
    delete_raw = bool(args.with_raw) and raw.exists()
    if not db_files and not delete_raw:
        print("nothing to delete")
        return 0

    plan = [str(p) for p in db_files] + ([f"{raw}/ (raw layer)"] if delete_raw else [])
    if not args.yes:
        if not sys.stdin.isatty():
            print("refusing to delete without --yes (not an interactive terminal)", file=sys.stderr)
            return 2
        print("This will permanently delete:\n  " + "\n  ".join(plan))
        if input("Continue? [y/N] ").strip().lower() not in ("y", "yes"):
            print("aborted")
            return 1

    try:
        with exclusive(db):  # refuse while an ingest holds the database
            for path in db_files:
                path.unlink(missing_ok=True)
            if delete_raw:
                shutil.rmtree(raw)
    except DatabaseBusy:
        print(f"an ingest is running on {db}: stop it before resetting", file=sys.stderr)
        return 1
    lock_path(db).unlink(missing_ok=True)
    print("deleted:\n  " + "\n  ".join(plan))
    return 0


def cmd_bench(args: argparse.Namespace) -> int:
    """Run the B2 synthetic benchmark and print one summary line per factor."""
    settings = _settings(args)
    try:
        report = asyncio.run(run_synthetic_bench(
            args.synthetic,
            seed_db=Path(args.seed_db) if args.seed_db else Path(settings.db_path),
            seed_raw_dir=Path(args.seed_raw_dir) if args.seed_raw_dir else Path(settings.raw_dir),
            settings=settings,
            mode="skip-extract" if args.skip_extract else "extract",
            max_seed=args.max_seed,
            work_root=Path(args.work_dir),
            keep=args.keep,
            repeat=args.repeat,
            log_level=args.log_level,
            results_dir=Path(args.results_dir) if args.results_dir else None,
        ))
    except (FileNotFoundError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    rows = [{k: r[k] for k in ("factor", "articles", "indexed", "pipeline_per_s", "capacity_articles_per_day", "db_mb")}
            | {"search_ms_p50": r["search"]["ms_p50"], "search_ms_p95": r["search"]["ms_p95"]}
            for r in report["results"]]
    print(json.dumps({"mode": report["mode"], "seed_articles": report["seed"]["articles"], "results": rows,
                      "report_files": report["report_files"]}, indent=2))
    return 0


def _factor(value: str) -> int:
    """argparse type for `--synthetic` factors."""
    try:
        return parse_factor(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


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

    p = sub.add_parser("reset", help="delete the database (and the raw layer with --with-raw)",
                       description="Delete the SQLite database and its -wal/-shm/.lock files; with --with-raw, "
                                   "also the raw layer. Refused while an ingest is running on the database. "
                                   "Logs (data/logs) and reports (bench/results) are kept.")
    p.add_argument("--with-raw", action="store_true", help="also delete the raw layer (settings.raw_dir)")
    p.add_argument("-y", "--yes", action="store_true", help="do not ask for confirmation (required when not in a terminal)")
    p.add_argument("--db", metavar="FILE", help=db_help)
    p.add_argument("--raw-dir", metavar="DIR", help="raw layer to delete with --with-raw (default: data/raw)")
    p.add_argument("--config", metavar="TOML", help=cfg_help)
    p.set_defaults(func=cmd_reset)

    p = sub.add_parser("bench", help="benchmarks: --synthetic replays a multiplied corpus offline (B2)",
                       description="B2 synthetic replay (DECISIONS §13): copies the already-ingested corpus N times "
                                   "(new ids, lightly perturbed text) and runs extract + index on it, offline. "
                                   "Reports throughput, articles/day capacity, DB size and search latency per factor.")
    p.add_argument("--synthetic", required=True, nargs="+", action="extend", type=_factor, metavar="xN",
                   help="corpus multiplication factors, e.g. --synthetic x1 x10 x100")
    p.add_argument("--skip-extract", action="store_true",
                   help="write copies as extracted documents and run only the index stage (fast, for big factors)")
    p.add_argument("--seed-db", metavar="FILE", help="database holding the seed corpus (default: settings.db_path)")
    p.add_argument("--seed-raw-dir", metavar="DIR", help="raw layer of the seed corpus (default: settings.raw_dir)")
    p.add_argument("--max-seed", type=int, metavar="N", help="use at most N seed articles")
    p.add_argument("--work-dir", default="data/bench/synthetic", metavar="DIR",
                   help="where the synthetic databases are built (default: %(default)s)")
    p.add_argument("--keep", action="store_true", help="keep the synthetic databases after measuring")
    p.add_argument("--repeat", type=int, default=5, metavar="N", help="runs of the query set per factor (default: %(default)s)")
    p.add_argument("--results-dir", metavar="DIR", help="where to write the report (default: settings.results_dir)")
    p.add_argument("--config", metavar="TOML", help=cfg_help + " (extract_workers, batch_size... used by the replay)")
    p.add_argument("--log-level", default="WARNING", choices=("DEBUG", "INFO", "WARNING", "ERROR"),
                   help="JSON log verbosity (default: %(default)s)")
    p.set_defaults(func=cmd_bench)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point (`newsearch` script); returns the exit code."""
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
