from pathlib import Path

import pytest

from newsearch.config import Feed
from newsearch.storage.store import Store
from newsearch.utils.urls import article_id, normalize_url

NOW = "2026-12-03T10:00:00.000Z"
LATER = "2026-12-03T10:05:00.000Z"


@pytest.fixture
def store(tmp_path: Path) -> Store:
    """Fresh store on a temporary file."""
    s = Store(tmp_path / "t.db")
    yield s
    s.close()


def _discover(store: Store, url: str, feed_id: int | None = None, now: str = NOW) -> bool:
    """Insert a discovered article for `url`; return True if it was new."""
    return store.insert_discovered(
        article_id=article_id(url), url=normalize_url(url), source_url=url, host="example.com", feed_id=feed_id,
        category="tech", title="t", feed_summary=None, published_at=now, published_at_source="rss", now=now,
    )


def test_upsert_feed_is_idempotent(store: Store) -> None:
    """Upserting the same feed twice returns the same id."""
    feed = Feed("Ex", "https://example.com/rss", "tech")
    assert store.upsert_feed(feed) == store.upsert_feed(feed)


def test_insert_discovered_is_idempotent_across_url_variants(store: Store) -> None:
    """URL variants of one article (tracking params, scheme, slash) insert one row."""
    assert _discover(store, "https://example.com/a?utm_source=x") is True
    assert _discover(store, "http://example.com/a/") is False
    assert store.status_counts()["discovered"] == 1


def test_claim_respects_next_attempt_at(store: Store) -> None:
    """A row with a future next_attempt_at is not claimed until it is due."""
    _discover(store, "https://example.com/a")
    row = store.claim("discovered", now=NOW, limit=10)[0]
    store.schedule_retry(row["id"], "discovered", error="timeout", next_attempt_at=LATER)
    assert store.claim("discovered", now=NOW, limit=10) == []
    assert store.next_due("discovered") == LATER
    assert [r["id"] for r in store.claim("discovered", now=LATER, limit=10)] == [row["id"]]
    assert store.get_article(row["id"])["attempts"] == 1


def test_claim_excludes_paused_hosts(store: Store) -> None:
    """Rows of paused hosts are neither claimed nor counted as due."""
    _discover(store, "https://example.com/a")
    assert store.claim("discovered", now=NOW, limit=10, exclude_hosts=frozenset({"example.com"})) == []
    assert store.next_due("discovered", exclude_hosts=frozenset({"example.com"})) is None


def test_guarded_transition_is_replay_safe(store: Store) -> None:
    """Replaying a transition from a status the row has left changes nothing."""
    _discover(store, "https://example.com/a")
    row_id = store.claim("discovered", now=NOW, limit=1)[0]["id"]
    assert store.transition(row_id, "discovered", "fetched", now=NOW, fetched_at=NOW) is True
    assert store.transition(row_id, "discovered", "fetched", now=NOW, fetched_at=NOW) is False
    assert store.get_article(row_id)["status"] == "fetched"


def test_transition_rejects_unknown_columns(store: Store) -> None:
    """A transition cannot set columns outside the whitelist (status included)."""
    _discover(store, "https://example.com/a")
    with pytest.raises(ValueError):
        store.transition(1, "discovered", "fetched", now=NOW, status="indexed")


def test_dead_and_requeue(store: Store) -> None:
    """A dead row is requeued into the stage it died in, with attempts reset."""
    _discover(store, "https://example.com/a")
    store.mark_dead(1, "discovered", error="timeout", now=NOW)
    assert store.get_article(1)["status"] == "dead"
    assert store.requeue("dead", now=LATER) == 1
    row = store.get_article(1)
    assert (row["status"], row["attempts"], row["dead_from"]) == ("discovered", 0, None)


def test_index_is_atomic_and_replay_safe(store: Store) -> None:
    """Indexing adds one FTS document per article, even when replayed; stemming works."""
    _discover(store, "https://example.com/a")
    store.transition(1, "discovered", "fetched", now=NOW)
    with store.tx():
        store.put_document(1, title="Central bank raises rates", body="Inflation remains high, the bank said.")
        store.transition(1, "fetched", "extracted", now=NOW)
    assert store.fts_count() == 0
    assert store.index_article(1, now=NOW) is True
    assert store.index_article(1, now=NOW) is False  # replay: no second FTS row
    assert store.fts_count() == 1
    hits = store.conn.execute("SELECT rowid FROM articles_fts WHERE articles_fts MATCH 'raising'").fetchall()
    assert [h[0] for h in hits] == [1]  # porter stemming: raising ~ raises


def test_failed_transaction_rolls_back(store: Store) -> None:
    """An exception inside tx() rolls every write back."""
    _discover(store, "https://example.com/a")
    with pytest.raises(RuntimeError):
        with store.tx():
            store.transition(1, "discovered", "fetched", now=NOW)
            raise RuntimeError("crash between two writes")
    assert store.get_article(1)["status"] == "discovered"


def test_content_hash_unique_except_duplicates(store: Store) -> None:
    """Two live articles cannot share a content hash; a duplicate can."""
    import sqlite3

    for url in ("https://example.com/a", "https://example.com/b", "https://example.com/c"):
        _discover(store, url)
    store.transition(1, "discovered", "extracted", now=NOW, content_hash="h")
    with pytest.raises(sqlite3.IntegrityError):
        store.transition(2, "discovered", "extracted", now=NOW, content_hash="h")
    assert store.transition(2, "discovered", "duplicate", now=NOW, content_hash="h", dup_of="x") is True
    assert store.find_original_by_content_hash("h", exclude_id=3)["id"] == 1


def test_runs_and_attempts(store: Store) -> None:
    """Runs are recorded and attempts get their host from the article or the feed."""
    feed_id = store.upsert_feed(Feed("Ex", "https://feeds.example.com/rss", "tech"))
    _discover(store, "https://example.com/a", feed_id=feed_id)
    store.start_run("r1", "feeds_5", now=NOW)
    store.log_attempt(run_id="r1", stage="discover", outcome="ok", started_at=NOW, feed_id=feed_id)
    store.log_attempt(run_id="r1", stage="fetch", outcome="ok", started_at=NOW, duration_ms=12.5, article_rowid=1)
    store.finish_run("r1", status="completed", summary={"ok": 1}, now=LATER)
    run = store.last_run()
    assert (run["status"], run["summary_json"]) == ("completed", '{"ok": 1}')
    # host is derived: from the feed for discover, from the article for the other stages
    hosts = [r["host"] for r in store.conn.execute("SELECT host FROM attempts_v ORDER BY id")]
    assert hosts == ["feeds.example.com", "example.com"]


def test_attempts_reference_existing_rows(store: Store) -> None:
    """Attempts must reference an existing article or feed."""
    import sqlite3

    with pytest.raises(sqlite3.IntegrityError):  # FK to articles
        store.log_attempt(run_id="r1", stage="fetch", outcome="ok", started_at=NOW, article_rowid=999)
    with pytest.raises(sqlite3.IntegrityError):  # FK to feeds
        store.log_attempt(run_id="r1", stage="discover", outcome="ok", started_at=NOW, feed_id=999)
    with pytest.raises(sqlite3.IntegrityError):  # an attempt is about an article or a feed
        store.log_attempt(run_id="r1", stage="fetch", outcome="ok", started_at=NOW)


# ---------------------------------------------------------------- SQL injection
EVIL = "x'); DROP TABLE articles; --"


def test_values_are_bound_never_interpolated(store: Store) -> None:
    """SQL-looking values are stored literally and cannot alter queries."""
    store.insert_discovered(
        article_id=article_id("https://example.com/a"), url=EVIL, source_url=EVIL, host=EVIL, feed_id=None,
        category=EVIL, title=EVIL, feed_summary=EVIL, published_at=NOW, published_at_source="rss", now=NOW,
    )
    store.transition(1, "discovered", "fetched", now=NOW, last_error=EVIL, raw_path=EVIL)
    row = store.get_article(1)
    assert (row["title"], row["last_error"], row["raw_path"]) == (EVIL, EVIL, EVIL)
    assert store.claim("fetched", now=NOW, limit=10, exclude_hosts=frozenset({EVIL, "a' OR '1'='1"})) == []
    assert store.next_due("fetched", exclude_hosts=frozenset({"a' OR '1'='1"})) == NOW
    assert store.status_counts()["fetched"] == 1  # table still there


@pytest.mark.parametrize("column", ["title = 'x', status", "status", "id", "title; DROP TABLE articles", "TITLE"])
def test_transition_column_names_are_whitelisted(store: Store, column: str) -> None:
    """Column names outside the whitelist are refused before any SQL runs."""
    _discover(store, "https://example.com/a")
    with pytest.raises(ValueError, match="unknown article columns"):
        store.transition(1, "discovered", "fetched", now=NOW, **{column: "x"})
    assert store.get_article(1)["status"] == "discovered"
