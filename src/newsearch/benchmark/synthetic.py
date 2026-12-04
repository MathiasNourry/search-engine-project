"""B2: synthetic replay benchmark (DECISIONS §13, axis "articles/day").

Starting from a real corpus already ingested (the *seed*), build a corpus N times larger and push it
through the real pipeline stages, offline:

1. **Seed**: the articles of an existing database that were indexed from their page, with their raw HTML.
2. **Copies**: for each factor N, every seed article is copied N times into a fresh database. Copy k gets
   a new URL (`?nsyn=k`, so a new `article_id`), and its HTML is lightly perturbed so it is not a duplicate:
   the canonical / og:url / twitter:url / <base> tags are removed (otherwise all copies would share the
   seed's canonical URL), and a unique token `nsynkx` is prepended to every paragraph (so content hashes differ).
3. **Replay**: the real `extract` + `index` stages run on that database (`pipeline.main.run_ingest`), with
   the same settings and metrics as a live run. With `skip_extract`, copies are written directly as
   extracted documents and only `index` runs (much faster and lighter, for the largest factors).
4. **Measure**: stage throughput, articles/day capacity (indexed / (extract + index wall time) x 86 400),
   database and raw sizes, and search latency (p50 / p95 over a fixed query set, full ranking path).

The network stage (fetch) is out of scope: its throughput is bounded by politeness (1 req/s per host)
and is measured by the live benchmark (B1).
"""

from __future__ import annotations

import gzip
import json
import os
import platform
import random
import re
import shutil
import sqlite3
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from newsearch import __version__
from newsearch.config import Config, Feed, Settings
from newsearch.monitoring.logs import get_logger
from newsearch.monitoring.metrics import percentile
from newsearch.pipeline.main import run_ingest
from newsearch.pipeline.stages import content_hash, word_count
from newsearch.search import search
from newsearch.storage.store import Store
from newsearch.utils.raw import raw_relpath, read_raw
from newsearch.utils.urls import article_id
from newsearch.utils.util import now_iso

log = get_logger("bench")

MODES = ("extract", "skip-extract")
COMMIT_EVERY = 2000
LARGE_EXTRACT_RUN = 200_000  # articles; beyond this, warn (time and disk) and suggest skip-extract
DEFAULT_QUERIES = (
    "election", "interest rates", "inflation", "football", "climate change", "vaccine",
    "artificial intelligence", "oil prices", "court ruling", "championship final",
)

_CANONICAL = re.compile(rb"<link\b[^>]*\brel\s*=\s*[\"']?canonical\b[^>]*>", re.I)
_URL_META = re.compile(rb"<meta\b[^>]*\b(?:property|name)\s*=\s*[\"']?(?:og:url|twitter:url)\b[^>]*>", re.I)
_BASE = re.compile(rb"<base\b[^>]*>", re.I)
_P_OPEN = re.compile(rb"<p(?=[\s>])[^>]*>", re.I)
_WORD = re.compile(r"[A-Za-z]{4,}")


def parse_factor(value: str) -> int:
    """`x10`, `X10` or `10` -> 10 (must be >= 1)."""
    raw = value.strip().lower().removeprefix("x")
    if not raw.isdigit() or int(raw) < 1:
        raise ValueError(f"invalid factor {value!r}: expected x1, x10, 100...")
    return int(raw)


def synthetic_url(url: str, k: int) -> str:
    """URL of copy `k`: the seed URL plus an `nsyn=k` query parameter (kept by URL normalization)."""
    return f"{url}{'&' if '?' in url else '?'}nsyn={k}"


def copy_token(k: int) -> str:
    """Unique word identifying copy `k` (one FTS token)."""
    return f"nsyn{k}x"


def perturb_html(body: bytes, token: str) -> bytes:
    """Drop canonical-URL hints and prepend `token` to every paragraph, so the copy is a distinct article."""
    for pattern in (_CANONICAL, _URL_META, _BASE):
        body = pattern.sub(b"", body)
    tok = token.encode("ascii") + b" "
    return _P_OPEN.sub(lambda m: m.group(0) + tok, body)


def perturb_text(text: str, token: str) -> str:
    """Text-level equivalent of `perturb_html`, for skip-extract mode."""
    return "\n".join(f"{token} {line}" if line.strip() else line for line in text.split("\n"))


# ---------------------------------------------------------------------------- seed
def load_seed(seed_db: Path, seed_raw_dir: Path, *, mode: str, max_seed: int | None) -> list[dict[str, Any]]:
    """Indexed articles of the seed database, with their raw HTML (extract) or their text (skip-extract)."""
    if not seed_db.exists():
        raise FileNotFoundError(f"no seed database at {seed_db}: run `newsearch ingest` first")
    conn = sqlite3.connect(f"file:{seed_db}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            """SELECT a.source_url, a.host, a.category, a.title, a.feed_summary, a.published_at,
                      a.published_at_source, a.raw_path, d.body,
                      f.name AS feed_name, f.url AS feed_url, f.category AS feed_category
               FROM articles a
               JOIN documents d ON d.id = a.id
               LEFT JOIN feeds f ON f.id = a.feed_id
               WHERE a.status = 'indexed' AND a.text_source = 'page' AND a.raw_path IS NOT NULL
               ORDER BY a.id"""
        ).fetchall()
    finally:
        conn.close()

    seed: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        if mode == "extract":
            try:
                item["html"] = read_raw(seed_raw_dir, row["raw_path"])
            except FileNotFoundError:
                continue
        seed.append(item)
        if max_seed and len(seed) >= max_seed:
            break
    if not seed:
        raise ValueError(f"the seed database {seed_db} has no indexed article with a raw page")
    return seed


# ---------------------------------------------------------------------------- corpus
def build_corpus(seed: list[dict[str, Any]], factor: int, work: Path, *, mode: str) -> dict[str, Any]:
    """Create `work/newsearch.db` (+ `work/raw/`) holding `factor` perturbed copies of every seed article."""
    if work.exists():
        shutil.rmtree(work)
    raw_dir = work / "raw"
    store = Store(work / "newsearch.db")
    t0 = time.perf_counter()
    raw_bytes = 0
    created = 0
    try:
        feed_ids: dict[str, int] = {}
        with store.tx():
            for s in seed:
                if s["feed_url"] and s["feed_url"] not in feed_ids:
                    feed_ids[s["feed_url"]] = store.upsert_feed(
                        Feed(s["feed_name"], s["feed_url"], s["feed_category"]))
        now = now_iso()
        store.conn.execute("BEGIN IMMEDIATE")
        for k in range(factor):
            token = copy_token(k)
            for s in seed:
                url = synthetic_url(s["source_url"], k)
                aid = article_id(url)
                store.insert_discovered(
                    article_id=aid, url=url, source_url=url, host=s["host"], feed_id=feed_ids.get(s["feed_url"]),
                    category=s["category"], title=s["title"], feed_summary=s["feed_summary"],
                    published_at=s["published_at"], published_at_source=s["published_at_source"], now=now,
                )
                row_id = store.get_by_article_id(aid)["id"]
                if mode == "extract":
                    rel = raw_relpath(aid)
                    path = raw_dir / rel
                    path.parent.mkdir(parents=True, exist_ok=True)
                    data = gzip.compress(perturb_html(s["html"], token), compresslevel=6, mtime=0)
                    path.write_bytes(data)  # no fsync: generation speed is not what is measured
                    raw_bytes += len(data)
                    store.transition(row_id, "discovered", "fetched", now=now, fetched_at=now,
                                     raw_path=rel, raw_bytes=len(data), http_status=200)
                else:
                    text = perturb_text(s["body"], token)
                    store.put_document(row_id, title=s["title"] or "(untitled)", body=text)
                    store.transition(row_id, "discovered", "extracted", now=now, fetched_at=now, extracted_at=now,
                                     content_hash=content_hash(text), word_count=word_count(text),
                                     text_source="page")
                created += 1
                if created % COMMIT_EVERY == 0:
                    store.conn.execute("COMMIT")
                    store.conn.execute("BEGIN IMMEDIATE")
        store.conn.execute("COMMIT")
    finally:
        store.close()
    return {"articles": created, "raw_bytes": raw_bytes, "generation_s": round(time.perf_counter() - t0, 2)}


# ---------------------------------------------------------------------------- queries
def build_queries(seed: list[dict[str, Any]], *, n_from_titles: int = 10, rng: random.Random | None = None) -> list[str]:
    """Fixed generic news queries + two-word queries taken from random seed titles (deterministic)."""
    rng = rng or random.Random(42)
    titles = [s["title"] for s in seed if s["title"]]
    picked = rng.sample(titles, min(n_from_titles, len(titles)))
    from_titles = [" ".join(_WORD.findall(t)[:2]) for t in picked]
    return list(DEFAULT_QUERIES) + [q for q in from_titles if q]


def measure_queries(db: Path, settings: Settings, queries: list[str], *, repeat: int) -> dict[str, Any]:
    """Latency of `search()` (FTS5 + recency re-ranking) for each query, `repeat` times, after one warm-up pass."""
    store = Store(db)
    try:
        for q in queries:  # warm-up: page cache, FTS structures
            search(store.conn, q, settings, k=10)
        latencies: list[float] = []
        hits: list[int] = []
        for _ in range(repeat):
            for q in queries:
                t0 = time.perf_counter()
                results = search(store.conn, q, settings, k=10)
                latencies.append((time.perf_counter() - t0) * 1000)
                hits.append(len(results))
    finally:
        store.close()
    return {
        "queries": len(queries), "runs": len(latencies),
        "ms_p50": percentile(latencies, 50), "ms_p95": percentile(latencies, 95),
        "ms_max": round(max(latencies), 2) if latencies else None,
        "avg_hits": round(sum(hits) / len(hits), 2) if hits else None,
    }


def _db_size_bytes(db: Path) -> int:
    """Database size after checkpointing the WAL into the main file."""
    conn = sqlite3.connect(db)
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    return sum(p.stat().st_size for p in (db, Path(f"{db}-wal")) if p.exists())


# ---------------------------------------------------------------------------- run
async def run_factor(seed: list[dict[str, Any]], factor: int, *, settings: Settings, mode: str, work: Path,
                     queries: list[str], repeat: int, log_level: str) -> dict[str, Any]:
    """Build, replay and measure one factor. Returns its result row."""
    log.info("bench.factor.start", extra={"factor": factor, "articles": factor * len(seed), "mode": mode})
    built = build_corpus(seed, factor, work, mode=mode)
    run_settings = settings.with_overrides(db_path=work / "newsearch.db", raw_dir=work / "raw",
                                           log_dir=work / "logs", results_dir=work / "results", max_wait_s=0.0)
    config = Config(name=f"synthetic_x{factor}", feeds=(Feed("synthetic", "https://synthetic.invalid/", "tech"),),
                    settings=run_settings)
    stages = ["extract", "index"] if mode == "extract" else ["index"]
    summary = await run_ingest(config, stages=stages, log_level=log_level)

    st = summary["stages"]
    walls = [st[s]["wall_s"] or 0.0 for s in stages]
    totals = summary["totals"]["by_status"]
    indexed = totals["indexed"]
    pipeline_per_s = indexed / sum(walls) if sum(walls) else None
    result = {
        "factor": factor,
        "articles": built["articles"],
        "generation_s": built["generation_s"],
        "indexed": indexed,
        "duplicate": totals["duplicate"],
        "rejected": totals["rejected"],
        "dead": totals["dead"],
        "index_consistent": summary["totals"]["index_consistent"],
        "extract_wall_s": st["extract"]["wall_s"],
        "extract_per_s": st["extract"]["throughput_per_s"],
        "index_wall_s": st["index"]["wall_s"],
        "index_per_s": st["index"]["throughput_per_s"],
        "pipeline_per_s": round(pipeline_per_s, 2) if pipeline_per_s else None,
        "capacity_articles_per_day": round(pipeline_per_s * 86_400) if pipeline_per_s else None,
        "db_bytes": (db_bytes := _db_size_bytes(work / "newsearch.db")),
        "db_mb": round(db_bytes / 1e6, 2),
        "raw_bytes": built["raw_bytes"],
        "raw_mb": round(built["raw_bytes"] / 1e6, 2),
        "search": measure_queries(work / "newsearch.db", run_settings, queries, repeat=repeat),
        "run_summary": summary,
    }
    log.info("bench.factor.end", extra={k: v for k, v in result.items() if k not in ("run_summary", "search")})
    return result


async def run_synthetic_bench(
    factors: list[int], *, seed_db: Path, seed_raw_dir: Path, settings: Settings, mode: str = "extract",
    max_seed: int | None = None, work_root: Path = Path("data/bench/synthetic"), keep: bool = False,
    repeat: int = 5, log_level: str = "WARNING", results_dir: Path | None = None,
) -> dict[str, Any]:
    """Run B2 for every factor and write `synthetic__<timestamp>.{json,md}` to `results_dir`."""
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    seed = load_seed(seed_db, seed_raw_dir, mode=mode, max_seed=max_seed)
    queries = build_queries(seed)
    largest = max(factors) * len(seed)
    if mode == "extract" and largest > LARGE_EXTRACT_RUN:
        est_mb = max(factors) * sum(len(s["html"]) for s in seed) / 4 / 1e6  # html compresses ~4x
        log.warning("bench.large_extract_run", extra={"articles": largest, "raw_estimate_mb": round(est_mb),
                                                      "hint": "consider --skip-extract for this factor"})
    started = datetime.now(UTC)
    rows = []
    for factor in sorted(set(factors)):
        work = work_root / f"x{factor}"
        try:
            rows.append(await run_factor(seed, factor, settings=settings, mode=mode, work=work, queries=queries,
                                         repeat=repeat, log_level=log_level))
        finally:
            if not keep and work.exists():
                shutil.rmtree(work)

    report = {
        "benchmark": "B2 synthetic replay",
        "started_at": started.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "mode": mode,
        "seed": {"db": str(seed_db), "articles": len(seed),
                 "raw_mb": round(sum(len(s.get("html", b"")) for s in seed) / 1e6, 2) if mode == "extract" else None},
        "queries": queries,
        "repeat": repeat,
        "settings": {"extract_workers": settings.extract_workers, "batch_size": settings.batch_size,
                     "extract_timeout_s": settings.extract_timeout_s},
        "environment": {"newsearch": __version__, "python": sys.version.split()[0], "platform": platform.platform(),
                        "cpu_count": os.cpu_count(), "sqlite": sqlite3.sqlite_version},
        "results": rows,
    }
    out_dir = results_dir or settings.results_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = out_dir / f"synthetic__{started:%Y%m%dT%H%M%SZ}"
    json_path, md_path = stem.with_suffix(".json"), stem.with_suffix(".md")
    json_path.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(report), encoding="utf-8")
    report["report_files"] = [str(json_path), str(md_path)]
    return report


def render_markdown(report: dict[str, Any]) -> str:
    """Markdown version of the B2 report: one row per factor."""
    env, seed = report["environment"], report["seed"]
    lines = [
        f"# B2 synthetic replay — {report['started_at']}",
        "",
        f"Mode **{report['mode']}** · seed: {seed['articles']} articles from `{seed['db']}` · "
        f"{env['cpu_count']} CPUs · {report['settings']['extract_workers']} extract workers · "
        f"Python {env['python']} · SQLite {env['sqlite']} · {env['platform']}",
        "",
        "| Factor | Articles | Indexed | Dup / rej / dead | Extract (art/s) | Index (art/s) | Pipeline (art/s) "
        "| Capacity (articles/day) | DB (MB) | Raw (MB) | Search p50 (ms) | Search p95 (ms) | Avg hits |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in report["results"]:
        s = r["search"]
        cap = f"{r['capacity_articles_per_day']:,}" if r["capacity_articles_per_day"] else "—"
        lines.append(
            f"| x{r['factor']} | {r['articles']:,} | {r['indexed']:,} | {r['duplicate']} / {r['rejected']} / {r['dead']} "
            f"| {r['extract_per_s'] or '—'} | {r['index_per_s'] or '—'} | {r['pipeline_per_s'] or '—'} | {cap} "
            f"| {r['db_mb']} | {r['raw_mb'] or '—'} | {s['ms_p50']} | {s['ms_p95']} | {s['avg_hits']} |"
        )
    lines += [
        "",
        "- *Pipeline (art/s)* = indexed / (extract + index wall time); *capacity* = that rate × 86 400. "
        "Fetching is excluded: it is bounded by politeness (≥ 1 s between requests per host), see the live benchmark.",
        f"- Search latency: full `search()` path (FTS5 top-500 BM25 + recency re-ranking, k = 10), "
        f"{len(report['queries'])} queries × {report['repeat']} runs after a warm-up pass.",
        f"- Queries: {', '.join(f'`{q}`' for q in report['queries'])}",
        "",
    ]
    return "\n".join(lines)
