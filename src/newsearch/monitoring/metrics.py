"""Run summary: the metrics of DECISIONS §11, computed from the DB (attempts log + articles) and
the run counters, written to the `runs` table and to `bench/results/<config>__<run_id>.{json,md}`.
"""

from __future__ import annotations

import json
import platform
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from newsearch import __version__
from newsearch.context import RunContext
from newsearch.utils.util import from_iso


def percentile(values: list[float], pct: float) -> float | None:
    """Nearest-rank percentile (None for an empty list)."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, round(pct / 100 * len(ordered)))
    return round(ordered[min(rank, len(ordered)) - 1], 2)


def _ratio(num: float, den: float) -> float | None:
    """num / den rounded to 4 decimals, None when den is 0."""
    return round(num / den, 4) if den else None


def _hours(a: str, b: str) -> float:
    """Hours from ISO timestamp `b` to `a`."""
    return (from_iso(a) - from_iso(b)).total_seconds() / 3600


def build_summary(
    ctx: RunContext, *, config_name: str, started_at: str, ended_at: str, status: str,
    stage_seconds: dict[str, float], host_stats: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Compute every run metric (per stage, dedup, extraction, politeness, freshness, hosts, totals)."""
    conn = ctx.store.conn
    run_id = ctx.run_id
    attempts = conn.execute("SELECT * FROM attempts_v WHERE run_id = ?", (run_id,)).fetchall()  # + derived host

    # -------------------------------------------------- per stage
    stages: dict[str, dict[str, Any]] = {}
    by_stage: dict[str, list[sqlite3.Row]] = defaultdict(list)
    for a in attempts:
        by_stage[a["stage"]].append(a)
    for stage in ("discover", "fetch", "extract", "index"):
        rows = by_stage.get(stage, [])
        outcomes = Counter(r["outcome"] for r in rows)
        errors = Counter(r["error_class"] for r in rows if r["error_class"])
        durations = [r["duration_ms"] for r in rows if r["duration_ms"] is not None]
        succeeded = outcomes["ok"] + outcomes["not_modified"] + outcomes["fallback"] + outcomes["duplicate"]
        wall = stage_seconds.get(stage)
        stages[stage] = {
            "wall_s": round(wall, 2) if wall is not None else None,
            "attempts": len(rows),
            "succeeded": succeeded,
            "throughput_per_s": round(succeeded / wall, 2) if wall else None,
            "outcomes": dict(outcomes),
            "error_classes": dict(errors),
            "failure_rate": _ratio(outcomes["retry"] + outcomes["dead"] + outcomes["rejected"] + outcomes["failed"],
                                   len(rows)),
            "latency_ms_p50": percentile(durations, 50),
            "latency_ms_p95": percentile(durations, 95),
        }

    # -------------------------------------------------- fetch: hosts and bytes
    fetch_rows = by_stage.get("fetch", [])
    per_host: dict[str, list[float]] = defaultdict(list)
    for r in fetch_rows:
        if r["outcome"] == "ok" and r["duration_ms"] is not None:
            per_host[r["host"]].append(r["duration_ms"])
    hosts = {
        h: {"ok": len(v), "latency_ms_p50": percentile(v, 50), "latency_ms_p95": percentile(v, 95),
            **({k: host_stats[h][k] for k in ("delay_s", "paused")} if host_stats and h in host_stats else {})}
        for h, v in sorted(per_host.items())
    }
    paused = sorted(h for h, st in (host_stats or {}).items() if st.get("paused"))
    bytes_fetched = sum(r["bytes"] or 0 for r in fetch_rows + by_stage.get("discover", []))

    # -------------------------------------------------- articles touched by this run
    indexed = conn.execute(
        """SELECT published_at, published_at_source, discovered_at, indexed_at FROM articles
           WHERE status = 'indexed' AND indexed_at >= ? AND indexed_at <= ?""",
        (started_at, ended_at),
    ).fetchall()
    dated = [r for r in indexed if r["published_at_source"] in ("rss", "page")]
    freshness = [_hours(r["indexed_at"], r["published_at"]) for r in dated]
    discovery = [_hours(r["discovered_at"], r["published_at"]) for r in dated]

    extracted = conn.execute(
        """SELECT text_source, word_count FROM articles
           WHERE extracted_at >= ? AND extracted_at <= ? AND status IN ('extracted', 'indexed')""",
        (started_at, ended_at),
    ).fetchall()
    words = [r["word_count"] for r in extracted if r["word_count"] is not None]
    all_errors = Counter(a["error_class"] for a in attempts if a["error_class"])

    c = ctx.counters
    entries = c["discover.entries"]
    deduped = c["dedup.canonical"] + c["dedup.content"]
    counts = ctx.store.status_counts()

    return {
        "run_id": run_id,
        "config": config_name,
        "status": status,
        "started_at": started_at,
        "ended_at": ended_at,
        "duration_s": round((from_iso(ended_at) - from_iso(started_at)).total_seconds(), 2),
        "settings": {k: str(v) for k, v in vars(ctx.settings).items()},
        "environment": {"newsearch": __version__, "python": sys.version.split()[0], "platform": platform.platform(),
                        "sqlite": sqlite3.sqlite_version},
        "stages": stages,
        "discover": {
            "feeds_ok": stages["discover"]["outcomes"].get("ok", 0),
            "feeds_not_modified": stages["discover"]["outcomes"].get("not_modified", 0),
            "feeds_failed": stages["discover"]["outcomes"].get("failed", 0),
            "feed_304_rate": _ratio(stages["discover"]["outcomes"].get("not_modified", 0), stages["discover"]["attempts"]),
            "entries_seen": entries,
            "new_articles": c["discover.new"],
            "already_known": c["discover.already_known"],
            "invalid_links": c["discover.invalid"],
        },
        "dedup": {
            "url_level_rate": _ratio(c["discover.already_known"], entries),
            "canonical": c["dedup.canonical"],
            "content_hash": c["dedup.content"],
            "doc_level_rate": _ratio(deduped, deduped + len(extracted)),
        },
        "extraction": {
            "extracted": len(extracted),
            "from_page": sum(1 for r in extracted if r["text_source"] == "page"),
            "from_feed_summary": sum(1 for r in extracted if r["text_source"] == "feed_summary"),
            "avg_words": round(sum(words) / len(words), 1) if words else None,
            "thin_content": all_errors["thin_content"],
        },
        "politeness": {"robots_blocked": all_errors["robots_disallow"], "robots_unavailable": all_errors["robots_unavailable"],
                       "paused_hosts": paused, "bytes_fetched": bytes_fetched},
        "freshness": {
            "indexed_in_run": len(indexed),
            "with_publication_date": len(dated),
            "freshness_lag_h_p50": percentile(freshness, 50),
            "freshness_lag_h_p95": percentile(freshness, 95),
            "discovery_lag_h_p50": percentile(discovery, 50),
            "discovery_lag_h_p95": percentile(discovery, 95),
        },
        "hosts": hosts,
        "totals": {"by_status": counts, "fts_documents": ctx.store.fts_count(),
                   "index_consistent": ctx.store.fts_count() == counts["indexed"]},
    }


def render_markdown(s: dict[str, Any]) -> str:
    """Render a run summary as the markdown report stored in bench/results."""
    st = s["stages"]
    lines = [
        f"# Run `{s['run_id']}` — config `{s['config']}`",
        "",
        f"Status **{s['status']}** · {s['started_at']} → {s['ended_at']} ({s['duration_s']} s) · "
        f"Python {s['environment']['python']} · SQLite {s['environment']['sqlite']}",
        "",
        "## Stages",
        "",
        "| Stage | Wall (s) | Attempts | Succeeded | Throughput (/s) | Failure rate | p50 (ms) | p95 (ms) | Errors |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for name in ("discover", "fetch", "extract", "index"):
        x = st[name]
        errs = ", ".join(f"{k}: {v}" for k, v in sorted(x["error_classes"].items())) or "—"
        lines.append(f"| {name} | {x['wall_s']} | {x['attempts']} | {x['succeeded']} | {x['throughput_per_s']} | "
                     f"{x['failure_rate']} | {x['latency_ms_p50']} | {x['latency_ms_p95']} | {errs} |")
    d, dd, ex, fr, po, tot = s["discover"], s["dedup"], s["extraction"], s["freshness"], s["politeness"], s["totals"]
    lines += [
        "",
        "## Pipeline",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Feeds ok / 304 / failed | {d['feeds_ok']} / {d['feeds_not_modified']} / {d['feeds_failed']} |",
        f"| Feed entries seen / new articles | {d['entries_seen']} / {d['new_articles']} |",
        f"| URL-level duplicate rate (entry already known) | {dd['url_level_rate']} |",
        f"| Duplicates by canonical URL / content hash | {dd['canonical']} / {dd['content_hash']} |",
        f"| Document-level duplicate rate | {dd['doc_level_rate']} |",
        f"| Extracted (page / feed summary) | {ex['extracted']} ({ex['from_page']} / {ex['from_feed_summary']}) |",
        f"| Average words per article | {ex['avg_words']} |",
        f"| Thin pages | {ex['thin_content']} |",
        f"| Robots blocked / robots unavailable | {po['robots_blocked']} / {po['robots_unavailable']} |",
        f"| Paused hosts (circuit breaker) | {', '.join(po['paused_hosts']) or '—'} |",
        f"| Bytes fetched | {po['bytes_fetched']:,} |",
        f"| Indexed in run (with publication date) | {fr['indexed_in_run']} ({fr['with_publication_date']}) |",
        f"| Freshness lag p50 / p95 (h) | {fr['freshness_lag_h_p50']} / {fr['freshness_lag_h_p95']} |",
        f"| Discovery lag p50 / p95 (h) | {fr['discovery_lag_h_p50']} / {fr['discovery_lag_h_p95']} |",
        f"| Status totals | {', '.join(f'{k}: {v}' for k, v in tot['by_status'].items())} |",
        f"| FTS documents = indexed rows | {tot['fts_documents']} = {tot['by_status']['indexed']} → "
        f"{'✅' if tot['index_consistent'] else '❌'} |",
        "",
        "## Hosts (fetch)",
        "",
        "| Host | OK | p50 (ms) | p95 (ms) | Delay (s) | Paused |",
        "|---|---|---|---|---|---|",
    ]
    for host, h in s["hosts"].items():
        lines.append(f"| {host} | {h['ok']} | {h['latency_ms_p50']} | {h['latency_ms_p95']} | "
                     f"{h.get('delay_s', '—')} | {h.get('paused', '—')} |")
    return "\n".join(lines) + "\n"


def write_report(summary: dict[str, Any], results_dir: Path) -> tuple[Path, Path]:
    """Write the summary as `<config>__<run_id>.json` and `.md`; return both paths."""
    results_dir.mkdir(parents=True, exist_ok=True)
    stem = results_dir / f"{summary['config']}__{summary['run_id']}"
    json_path, md_path = stem.with_suffix(".json"), stem.with_suffix(".md")
    json_path.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(summary), encoding="utf-8")
    return json_path, md_path
