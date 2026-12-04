"""SQLite store: pipeline state + raw/silver metadata + FTS5 index in one file (DECISIONS §3, §8).

Design rules
- The `articles` table *is* the work queue: a stage claims rows with `status = <input>` and
  `next_attempt_at <= now`, processes them, and commits the transition.
- No "in progress" status is ever persisted. A step that did not commit did not happen.
- Every transition is guarded (`WHERE id = ? AND status = <expected>`), so a replayed step is a no-op.
- `extracted -> indexed` and the FTS insert happen in the same transaction: state and index cannot diverge.
- One connection, one writer (the main process). WAL lets `search` read while `ingest` writes.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from newsearch.config import Feed
from newsearch.utils.urls import host_of

STATUSES = ("discovered", "fetched", "extracted", "indexed", "duplicate", "rejected", "dead")
TERMINAL_STATUSES = frozenset({"indexed", "duplicate", "rejected", "dead"})
# Forward path: the status each stage consumes.
STAGE_INPUT = {"fetch": "discovered", "extract": "fetched", "index": "extracted"}

_STATUS_CHECK = ", ".join(f"'{s}'" for s in STATUSES)

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS feeds (
    id                   INTEGER PRIMARY KEY,
    url                  TEXT NOT NULL UNIQUE,
    name                 TEXT NOT NULL,
    category             TEXT NOT NULL,
    host                 TEXT NOT NULL,
    etag                 TEXT,
    last_modified        TEXT,
    last_fetched_at      TEXT,
    last_status          INTEGER,
    last_error           TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS articles (
    id                  INTEGER PRIMARY KEY,            -- surrogate key, also the FTS rowid
    article_id          TEXT NOT NULL UNIQUE,           -- sha256(normalized url)
    url                 TEXT NOT NULL,                  -- normalized url
    source_url          TEXT NOT NULL,                  -- url as seen in the feed (what we fetch)
    canonical_url       TEXT,
    feed_id             INTEGER REFERENCES feeds(id),
    host                TEXT NOT NULL,                  -- host of the ARTICLE url (politeness key); differs from
                                                        -- the feed host (feeds.bbci.co.uk vs www.bbc.com)
    category            TEXT,
    title               TEXT,
    feed_summary        TEXT,
    published_at        TEXT,
    published_at_source TEXT,                           -- rss | page | fetched_at
    discovered_at       TEXT NOT NULL,
    fetched_at          TEXT,
    extracted_at        TEXT,
    indexed_at          TEXT,
    status              TEXT NOT NULL DEFAULT 'discovered' CHECK (status IN ({_STATUS_CHECK})),
    attempts            INTEGER NOT NULL DEFAULT 0,     -- failed attempts in the current stage
    next_attempt_at     TEXT NOT NULL,
    last_error          TEXT,
    reject_reason       TEXT,
    dead_from           TEXT,                           -- status the item was in when it died (for requeue)
    http_status         INTEGER,
    raw_path            TEXT,
    raw_bytes           INTEGER,
    text_source         TEXT,                           -- page | feed_summary
    content_hash        TEXT,
    word_count          INTEGER,
    dup_of              TEXT,                           -- article_id of the original
    simhash             INTEGER
);
CREATE INDEX IF NOT EXISTS ix_articles_queue ON articles(status, next_attempt_at);
CREATE INDEX IF NOT EXISTS ix_articles_canonical ON articles(canonical_url);
CREATE INDEX IF NOT EXISTS ix_articles_url ON articles(url);
CREATE UNIQUE INDEX IF NOT EXISTS ux_articles_content_hash
    ON articles(content_hash) WHERE content_hash IS NOT NULL AND status <> 'duplicate';

-- Silver layer: extracted text. Also the external content table of the FTS index (body stored once).
CREATE TABLE IF NOT EXISTS documents (
    id    INTEGER PRIMARY KEY REFERENCES articles(id),
    title TEXT NOT NULL,
    body  TEXT NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS articles_fts USING fts5(
    title, body,
    content = 'documents', content_rowid = 'id',
    tokenize = 'porter unicode61'
);

-- Event log: one row per attempt of any stage (feed or article). Source of the run metrics.
CREATE TABLE IF NOT EXISTS attempts (
    id            INTEGER PRIMARY KEY,
    run_id        TEXT NOT NULL,
    stage         TEXT NOT NULL,
    outcome       TEXT NOT NULL,     -- ok | not_modified | retry | dead | rejected | duplicate | fallback | skipped
    article_rowid INTEGER REFERENCES articles(id),
    feed_id       INTEGER REFERENCES feeds(id),
    attempt       INTEGER,
    started_at    TEXT NOT NULL,
    duration_ms   REAL,
    error_class   TEXT,
    http_status   INTEGER,
    bytes         INTEGER,
    CHECK (article_rowid IS NOT NULL OR feed_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS ix_attempts_run ON attempts(run_id, stage);

-- Attempts with their host, derived from the article (fetch/extract/index) or the feed (discover).
CREATE VIEW IF NOT EXISTS attempts_v AS
    SELECT t.*, COALESCE(a.host, f.host) AS host
    FROM attempts t
    LEFT JOIN articles a ON a.id = t.article_rowid
    LEFT JOIN feeds f ON f.id = t.feed_id;

CREATE TABLE IF NOT EXISTS runs (
    run_id       TEXT PRIMARY KEY,
    config_name  TEXT NOT NULL,
    started_at   TEXT NOT NULL,
    ended_at     TEXT,
    status       TEXT NOT NULL,      -- running | completed | interrupted | failed
    summary_json TEXT
);
"""

# Columns a transition may set. The UPDATE statement is assembled from this tuple only: a column
# name coming from a caller never reaches the SQL text (values are always bound parameters).
ARTICLE_COLUMNS: tuple[str, ...] = (
    "canonical_url", "title", "published_at", "published_at_source", "fetched_at", "extracted_at",
    "indexed_at", "attempts", "next_attempt_at", "last_error", "reject_reason", "dead_from",
    "http_status", "raw_path", "raw_bytes", "text_source", "content_hash", "word_count", "dup_of", "simhash",
)


class Store:
    """Access layer over the SQLite file: queue operations, guarded transitions, index, attempts and runs."""

    def __init__(self, path: str | Path) -> None:
        """Open (or create) the database in WAL mode with foreign keys on, and apply the schema."""
        path_str = str(path)
        if path_str != ":memory:":
            Path(path_str).parent.mkdir(parents=True, exist_ok=True)
        self.path = path_str
        self.conn = sqlite3.connect(path_str, isolation_level=None, timeout=30)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode = WAL")
        self.conn.execute("PRAGMA synchronous = NORMAL")
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.execute("PRAGMA busy_timeout = 30000")
        self.conn.executescript(SCHEMA)
        self._tx_depth = 0

    def close(self) -> None:
        """Close the connection."""
        self.conn.close()

    # ------------------------------------------------------------------ transactions
    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """`BEGIN IMMEDIATE ... COMMIT`; nested calls join the outer transaction."""
        if self._tx_depth:
            self._tx_depth += 1
            try:
                yield self.conn
            finally:
                self._tx_depth -= 1
            return
        self.conn.execute("BEGIN IMMEDIATE")
        self._tx_depth = 1
        try:
            yield self.conn
        except BaseException:
            self._tx_depth = 0
            self.conn.execute("ROLLBACK")
            raise
        self._tx_depth = 0
        self.conn.execute("COMMIT")

    # ------------------------------------------------------------------ feeds
    def upsert_feed(self, feed: Feed) -> int:
        """Insert the feed or refresh its name and category; return its id."""
        row = self.conn.execute(
            """INSERT INTO feeds (url, name, category, host) VALUES (?, ?, ?, ?)
               ON CONFLICT(url) DO UPDATE SET name = excluded.name, category = excluded.category
               RETURNING id""",
            (feed.url, feed.name, feed.category, host_of(feed.url)),
        ).fetchone()
        return int(row["id"])

    def get_feed(self, feed_id: int) -> sqlite3.Row:
        """Feed row by id (conditional-GET validators and health counters included)."""
        return self.conn.execute("SELECT * FROM feeds WHERE id = ?", (feed_id,)).fetchone()

    def record_feed_success(
        self, feed_id: int, *, http_status: int, etag: str | None, last_modified: str | None, now: str
    ) -> None:
        """Record a successful feed fetch: reset failures, keep the new ETag / Last-Modified."""
        self.conn.execute(
            """UPDATE feeds SET last_fetched_at = ?, last_status = ?, last_error = NULL, consecutive_failures = 0,
                      etag = COALESCE(?, etag), last_modified = COALESCE(?, last_modified)
               WHERE id = ?""",
            (now, http_status, etag, last_modified, feed_id),
        )

    def record_feed_failure(self, feed_id: int, *, http_status: int | None, error: str, now: str) -> None:
        """Record a failed feed fetch and increment its consecutive failure count."""
        self.conn.execute(
            """UPDATE feeds SET last_fetched_at = ?, last_status = ?, last_error = ?,
                      consecutive_failures = consecutive_failures + 1
               WHERE id = ?""",
            (now, http_status, error, feed_id),
        )

    # ------------------------------------------------------------------ articles: queue
    def insert_discovered(
        self,
        *,
        article_id: str,
        url: str,
        source_url: str,
        host: str,
        feed_id: int | None,
        category: str | None,
        title: str | None,
        feed_summary: str | None,
        published_at: str | None,
        published_at_source: str | None,
        now: str,
    ) -> bool:
        """Idempotent insert. Returns True if the article is new."""
        cur = self.conn.execute(
            """INSERT INTO articles (article_id, url, source_url, host, feed_id, category, title, feed_summary,
                                    published_at, published_at_source, discovered_at, next_attempt_at, status)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'discovered')
               ON CONFLICT(article_id) DO NOTHING""",
            (article_id, url, source_url, host, feed_id, category, title, feed_summary,
             published_at, published_at_source, now, now),
        )
        return cur.rowcount == 1

    def claim(self, status: str, *, now: str, limit: int, exclude_hosts: frozenset[str] = frozenset()) -> list[sqlite3.Row]:
        """Rows ready for processing. Nothing is locked or marked: single writer, guarded transitions."""
        marks = ",".join("?" * len(exclude_hosts))  # placeholders only; host values are bound
        host_filter = f"AND host NOT IN ({marks})" if exclude_hosts else ""
        return self.conn.execute(
            f"""SELECT * FROM articles WHERE status = ? AND next_attempt_at <= ? {host_filter}
                ORDER BY next_attempt_at, id LIMIT ?""",
            (status, now, *exclude_hosts, limit),
        ).fetchall()

    def next_due(self, status: str, *, exclude_hosts: frozenset[str] = frozenset()) -> str | None:
        """Earliest `next_attempt_at` among pending rows of a status (None if the queue is empty)."""
        if exclude_hosts:
            marks = ",".join("?" * len(exclude_hosts))
            row = self.conn.execute(
                f"SELECT MIN(next_attempt_at) AS due FROM articles WHERE status = ? AND host NOT IN ({marks})",
                (status, *exclude_hosts),
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT MIN(next_attempt_at) AS due FROM articles WHERE status = ?", (status,)
            ).fetchone()
        return row["due"]

    def get_article(self, row_id: int) -> sqlite3.Row | None:
        """Article row by surrogate id."""
        return self.conn.execute("SELECT * FROM articles WHERE id = ?", (row_id,)).fetchone()

    def get_by_article_id(self, article_id: str) -> sqlite3.Row | None:
        """Article row by article_id (sha256 of the normalized URL)."""
        return self.conn.execute("SELECT * FROM articles WHERE article_id = ?", (article_id,)).fetchone()

    def find_original_by_content_hash(self, content_hash: str, *, exclude_id: int) -> sqlite3.Row | None:
        """Another non-duplicate article with the same content hash, if any."""
        return self.conn.execute(
            "SELECT * FROM articles WHERE content_hash = ? AND status <> 'duplicate' AND id <> ?",
            (content_hash, exclude_id),
        ).fetchone()

    def find_original_by_canonical(self, canonical_url: str, *, exclude_id: int) -> sqlite3.Row | None:
        """Another non-duplicate article whose normalized or canonical URL equals `canonical_url`."""
        return self.conn.execute(
            """SELECT * FROM articles
               WHERE (url = ? OR canonical_url = ?) AND status <> 'duplicate' AND id <> ?
               ORDER BY id LIMIT 1""",
            (canonical_url, canonical_url, exclude_id),
        ).fetchone()

    # ------------------------------------------------------------------ articles: transitions
    def transition(self, row_id: int, expected: str, new: str, *, now: str, **fields: Any) -> bool:
        """Guarded state change. Forward moves reset the retry counter and make the row due immediately.

        Returns False (and changes nothing) if the row is not in `expected` status any more.
        """
        if new not in STATUSES:
            raise ValueError(f"unknown status {new!r}")
        unknown = set(fields) - set(ARTICLE_COLUMNS)
        if unknown:
            raise ValueError(f"unknown article columns {sorted(unknown)}")
        values = {"attempts": 0, "next_attempt_at": now, **fields}
        columns = [c for c in ARTICLE_COLUMNS if c in values]  # identifiers taken from the whitelist
        assignments = ", ".join(f"{c} = ?" for c in columns)
        cur = self.conn.execute(
            f"UPDATE articles SET status = ?, {assignments} WHERE id = ? AND status = ?",
            (new, *(values[c] for c in columns), row_id, expected),
        )
        return cur.rowcount == 1

    def schedule_retry(self, row_id: int, expected: str, *, error: str, next_attempt_at: str,
                       http_status: int | None = None) -> bool:
        """Count a failed attempt and push `next_attempt_at` back; the row stays in its status."""
        cur = self.conn.execute(
            """UPDATE articles SET attempts = attempts + 1, last_error = ?, next_attempt_at = ?,
                      http_status = COALESCE(?, http_status)
               WHERE id = ? AND status = ?""",
            (error, next_attempt_at, http_status, row_id, expected),
        )
        return cur.rowcount == 1

    def mark_dead(self, row_id: int, expected: str, *, error: str, now: str, http_status: int | None = None) -> bool:
        """Move a row to `dead` after its last failed attempt, remembering the stage it died in."""
        cur = self.conn.execute(
            """UPDATE articles SET status = 'dead', dead_from = ?, attempts = attempts + 1, last_error = ?,
                      next_attempt_at = ?, http_status = COALESCE(?, http_status)
               WHERE id = ? AND status = ?""",
            (expected, error, now, http_status, row_id, expected),
        )
        return cur.rowcount == 1

    def requeue(self, status: str, *, now: str) -> int:
        """Give terminal failures another chance. `dead` rows go back to the stage they died in."""
        if status == "dead":
            cur = self.conn.execute(
                """UPDATE articles SET status = dead_from, dead_from = NULL, attempts = 0, next_attempt_at = ?
                   WHERE status = 'dead' AND dead_from IS NOT NULL""",
                (now,),
            )
        elif status == "rejected":
            cur = self.conn.execute(
                """UPDATE articles SET status = 'discovered', reject_reason = NULL, attempts = 0, next_attempt_at = ?
                   WHERE status = 'rejected'""",
                (now,),
            )
        else:
            raise ValueError("only 'dead' and 'rejected' can be requeued")
        return cur.rowcount

    # ------------------------------------------------------------------ silver layer + index
    def put_document(self, row_id: int, *, title: str, body: str) -> None:
        """Store extracted text. Overwrites are safe: a row is only indexed once (frozen first version)."""
        self.conn.execute(
            """INSERT INTO documents (id, title, body) VALUES (?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET title = excluded.title, body = excluded.body""",
            (row_id, title, body),
        )

    def index_article(self, row_id: int, *, now: str) -> bool:
        """`extracted -> indexed` + FTS insert, atomically. A replay is a no-op (guarded transition)."""
        with self.tx():
            doc = self.conn.execute("SELECT title, body FROM documents WHERE id = ?", (row_id,)).fetchone()
            if doc is None:
                raise LookupError(f"article {row_id} has no extracted document")
            if not self.transition(row_id, "extracted", "indexed", now=now, indexed_at=now):
                return False
            self.conn.execute(
                "INSERT INTO articles_fts (rowid, title, body) VALUES (?, ?, ?)", (row_id, doc["title"], doc["body"])
            )
            return True

    # ------------------------------------------------------------------ attempts + runs
    def log_attempt(
        self,
        *,
        run_id: str,
        stage: str,
        outcome: str,
        started_at: str,
        duration_ms: float | None = None,
        article_rowid: int | None = None,
        feed_id: int | None = None,
        attempt: int | None = None,
        error_class: str | None = None,
        http_status: int | None = None,
        nbytes: int | None = None,
    ) -> None:
        """Append one attempt (of an article or a feed) to the event log."""
        self.conn.execute(
            """INSERT INTO attempts (run_id, stage, outcome, article_rowid, feed_id, attempt, started_at,
                                     duration_ms, error_class, http_status, bytes)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (run_id, stage, outcome, article_rowid, feed_id, attempt, started_at,
             duration_ms, error_class, http_status, nbytes),
        )

    def start_run(self, run_id: str, config_name: str, *, now: str) -> None:
        """Register a new run with status `running`."""
        self.conn.execute(
            "INSERT INTO runs (run_id, config_name, started_at, status) VALUES (?, ?, ?, 'running')",
            (run_id, config_name, now),
        )

    def finish_run(self, run_id: str, *, status: str, summary: dict[str, Any], now: str) -> None:
        """Close a run with its final status and JSON summary."""
        self.conn.execute(
            "UPDATE runs SET ended_at = ?, status = ?, summary_json = ? WHERE run_id = ?",
            (now, status, json.dumps(summary, default=str), run_id),
        )

    def last_run(self) -> sqlite3.Row | None:
        """Most recently started run, or None."""
        return self.conn.execute("SELECT * FROM runs ORDER BY started_at DESC LIMIT 1").fetchone()

    # ------------------------------------------------------------------ introspection
    def status_counts(self) -> dict[str, int]:
        """Number of articles per status (every status present, zeros included)."""
        counts = {s: 0 for s in STATUSES}
        for row in self.conn.execute("SELECT status, COUNT(*) AS n FROM articles GROUP BY status"):
            counts[row["status"]] = row["n"]
        return counts

    def fts_count(self) -> int:
        """Number of documents actually in the FTS index.

        With an external content table, `SELECT count(*) FROM articles_fts` would read `documents`
        (which also holds extracted-but-not-indexed rows). The `_docsize` shadow table has exactly
        one row per indexed document.
        """
        return int(self.conn.execute("SELECT COUNT(*) FROM articles_fts_docsize").fetchone()[0])
