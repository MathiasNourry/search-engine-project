"""Search: FTS5 BM25 x recency decay (DECISIONS §9).

score = relevance x (alpha + (1 - alpha) x 2^(-age_hours / half_life))
relevance = -bm25(articles_fts, title_weight, body_weight)   (FTS5's bm25 is negative: lower = better)

Two phases: FTS5 returns the top `CANDIDATES` by BM25, then the recency factor re-ranks them
in Python (no dependency on SQLite's optional math functions).

The served link is the URL that was actually fetched (`source_url`). The normalized / canonical forms
are identity keys only: they force https and drop parameters, so they are not guaranteed to resolve.
"""

from __future__ import annotations

import re
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime

from newsearch.config import Settings
from newsearch.utils.util import from_iso, utcnow

CANDIDATES = 500
MAX_TOKENS = 32
_TOKEN = re.compile(r"\w+", re.UNICODE)


@dataclass
class SearchResult:
    """One ranked hit: what is served (title, link, source, date) and the score breakdown."""
    title: str
    link: str
    source: str | None
    category: str | None
    published_at: str | None
    score: float
    relevance: float
    recency: float

    def as_dict(self) -> dict[str, object]:
        """Plain dict, for `--json` output."""
        return asdict(self)


def build_match(query: str, mode: str = "and") -> str | None:
    """Turn free text into a safe FTS5 MATCH expression.

    Every token is double-quoted, so user input can never be parsed as FTS5 syntax
    (`C++`, `AT&T`, `"`, `NEAR`, `-`, `:`...). Tokens are split like the unicode61 tokenizer does.
    """
    seen: dict[str, None] = {}
    for tok in _TOKEN.findall(query.lower()):
        seen.setdefault(tok, None)
    tokens = list(seen)[:MAX_TOKENS]
    if not tokens:
        return None
    joiner = " AND " if mode == "and" else " OR "
    return joiner.join(f'"{t}"' for t in tokens)


def recency_factor(age_hours: float, *, floor: float, half_life_hours: float) -> float:
    """alpha + (1 - alpha) * 2^(-age / half_life), with ages below 0 counted as 0."""
    return floor + (1 - floor) * 2 ** (-max(0.0, age_hours) / half_life_hours)


def _candidates(conn: sqlite3.Connection, match: str, s: Settings) -> list[sqlite3.Row]:
    """Top BM25 candidates (title and body weighted) among indexed articles for a MATCH expression."""
    return conn.execute(
        """SELECT a.id, a.title, a.source_url AS link, a.category, a.published_at,
                  f.name AS source, -bm25(articles_fts, ?, ?) AS relevance
           FROM articles_fts
           JOIN articles a ON a.id = articles_fts.rowid
           LEFT JOIN feeds f ON f.id = a.feed_id
           WHERE articles_fts MATCH ? AND a.status = 'indexed'
           ORDER BY bm25(articles_fts, ?, ?)
           LIMIT ?""",
        (s.title_weight, s.body_weight, match, s.title_weight, s.body_weight, CANDIDATES),
    ).fetchall()


def search(conn: sqlite3.Connection, query: str, settings: Settings, *, k: int = 10, sort: str = "relevance",
           now: datetime | None = None) -> list[SearchResult]:
    """AND of all query terms; falls back to OR when AND finds nothing."""
    rows: list[sqlite3.Row] = []
    for mode in ("and", "or"):
        match = build_match(query, mode)
        if match is None:
            return []
        rows = _candidates(conn, match, settings)
        if rows:
            break

    now = now or utcnow()
    results = []
    for r in rows:
        age_h = (now - from_iso(r["published_at"])).total_seconds() / 3600 if r["published_at"] else 1e6
        rec = recency_factor(age_h, floor=settings.recency_floor, half_life_hours=settings.half_life_hours)
        results.append(SearchResult(title=r["title"], link=r["link"], source=r["source"], category=r["category"],
                                    published_at=r["published_at"], score=r["relevance"] * rec,
                                    relevance=r["relevance"], recency=rec))
    if sort == "recency":
        results.sort(key=lambda x: x.published_at or "", reverse=True)
    else:
        results.sort(key=lambda x: x.score, reverse=True)
    return results[:k]
