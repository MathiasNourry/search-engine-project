"""Query sanitization and ranking (DECISIONS §9). Works directly on the store, no network."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from newsearch.config import Feed, Settings
from newsearch.search import build_match, recency_factor, search
from newsearch.storage.store import Store
from newsearch.utils.urls import article_id
from newsearch.utils.util import to_iso

NOW = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)


@pytest.fixture
def store(tmp_path: Path) -> Store:
    """Fresh store on a temporary file."""
    s = Store(tmp_path / "s.db")
    yield s
    s.close()


def add_doc(store: Store, slug: str, title: str, body: str, age_hours: float, *, index: bool = True) -> int:
    """Insert an article `age_hours` old, with its document, and index it unless `index=False`."""
    published = to_iso(NOW - timedelta(hours=age_hours))
    with store.tx():
        feed_id = store.upsert_feed(Feed("Test Feed", "https://feed.test/rss", "business"))
        url = f"https://news.test/{slug}"
        store.insert_discovered(article_id=article_id(url), url=url, source_url=url, host="news.test",
                                feed_id=feed_id, category="business", title=title, feed_summary=None,
                                published_at=published, published_at_source="rss", now=published)
        row_id = store.get_by_article_id(article_id(url))["id"]
        store.put_document(row_id, title=title, body=body)
        store.transition(row_id, "discovered", "extracted", now=published)
    if index:
        store.index_article(row_id, now=published)
    return row_id


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("inflation", '"inflation"'),
        ("Central Bank", '"central" AND "bank"'),
        ("C++", '"c"'),
        ("AT&T merger", '"at" AND "t" AND "merger"'),
        ('"unclosed quote', '"unclosed" AND "quote"'),
        ("NEAR(a b) OR -x:y*", '"near" AND "a" AND "b" AND "or" AND "x" AND "y"'),
        ("bank bank BANK", '"bank"'),
        ("Zürich économie", '"zürich" AND "économie"'),
        ("   ", None),
        ("!!!", None),
    ],
)
def test_build_match_never_produces_fts_syntax(query: str, expected: str | None) -> None:
    """User input becomes quoted tokens only: no FTS5 operator survives."""
    assert build_match(query) == expected


@pytest.mark.parametrize("query", ["C++", "AT&T", '"', "a AND", "NEAR(", "*", "title:x", "-", "^start", "' OR 1=1 --"])
def test_any_query_runs_without_error(store: Store, query: str) -> None:
    """Hostile or odd queries run without raising."""
    add_doc(store, "a", "AT&T and C++", "Telecom company AT&T hires C++ developers.", 1)
    search(store.conn, query, Settings(), now=NOW)  # must not raise


def test_recency_factor_bounds() -> None:
    """The decay is 1 when fresh, 0.75 at one half-life, floors at alpha, ignores future dates."""
    assert recency_factor(0, floor=0.5, half_life_hours=48) == 1.0
    assert recency_factor(48, floor=0.5, half_life_hours=48) == pytest.approx(0.75)
    assert recency_factor(10_000, floor=0.5, half_life_hours=48) == pytest.approx(0.5)
    assert recency_factor(-5, floor=0.5, half_life_hours=48) == 1.0  # future dates are not boosted


def test_fresh_article_wins_between_equal_matches(store: Store) -> None:
    """With equal BM25, the fresher article ranks first."""
    body = "The central bank raised interest rates to fight inflation."
    add_doc(store, "old", "Rates decision", body, age_hours=24 * 7)
    add_doc(store, "new", "Rates decision", body + " ", age_hours=2)
    results = search(store.conn, "interest rates", Settings(), now=NOW)
    assert [r.link for r in results] == ["https://news.test/new", "https://news.test/old"]


def test_strong_old_match_beats_weak_fresh_match(store: Store) -> None:
    """The recency floor keeps a strong two-week-old match above a weak fresh one."""
    add_doc(store, "strong", "Inflation inflation: the inflation report",
            "Inflation is the topic. Inflation rose; inflation expectations too.", age_hours=24 * 14)
    add_doc(store, "weak", "Football results",
            "Weekend football results. " * 20 + "A pundit mentioned inflation once.", age_hours=1)
    results = search(store.conn, "inflation", Settings(), now=NOW)
    assert results[0].link == "https://news.test/strong"


def test_title_weight_matters(store: Store) -> None:
    """A match in the title outranks the same match in the body."""
    add_doc(store, "title", "Election results", "Officials counted the ballots overnight in many districts.", 5)
    add_doc(store, "body", "Overnight count", "Officials published election results overnight in many districts.", 5)
    results = search(store.conn, "election", Settings(), now=NOW)
    assert results[0].link == "https://news.test/title"


def test_or_fallback_when_and_finds_nothing(store: Store) -> None:
    """When no article has every term, any-term matches are returned."""
    add_doc(store, "a", "Tennis final", "The tennis final went to five sets.", 3)
    results = search(store.conn, "tennis cricket", Settings(), now=NOW)
    assert [r.link for r in results] == ["https://news.test/a"]


def test_stemming(store: Store) -> None:
    """Porter stemming matches inflected forms (selling ~ sell)."""
    add_doc(store, "a", "Markets", "Investors were selling shares amid rising yields.", 3)
    assert search(store.conn, "sell share rise", Settings(), now=NOW)


def test_only_indexed_articles_are_returned(store: Store) -> None:
    """Extracted-but-unindexed articles are invisible to search."""
    add_doc(store, "a", "Vaccine trial", "A vaccine trial showed strong results.", 3, index=False)
    assert search(store.conn, "vaccine", Settings(), now=NOW) == []


def test_sort_by_recency_and_k(store: Store) -> None:
    """`sort=recency` orders by publication date and `k` caps the list."""
    for i, age in enumerate([30, 5, 60, 1]):
        add_doc(store, f"d{i}", f"Climate story {i}", "Climate policy news.", age)
    results = search(store.conn, "climate", Settings(), k=3, sort="recency", now=NOW)
    assert [r.link for r in results] == ["https://news.test/d3", "https://news.test/d1", "https://news.test/d0"]
