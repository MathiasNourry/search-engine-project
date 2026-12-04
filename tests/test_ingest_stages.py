"""Stages `discover` and `fetch` end to end against local fake sites (DECISIONS §1, §3, §6, §7)."""

import asyncio
from pathlib import Path

from newsearch.config import Feed
from newsearch.pipeline.discover import run_discover
from newsearch.pipeline.fetch import run_fetch
from newsearch.utils.http import PoliteClient
from newsearch.utils.raw import read_raw
from newsearch.utils.util import now_iso

from .helpers import article_html, rss

LONG_SUMMARY = "Summary sentence about the economy and markets. " * 8  # > 200 chars


async def _discover_and_fetch(ctx, feeds) -> None:  # noqa: ANN001
    """Run the discover then fetch stages with one client."""
    async with PoliteClient(ctx.settings) as client:
        await run_discover(ctx, client, tuple(feeds))
        await run_fetch(ctx, client)


def test_discover_is_idempotent_and_uses_conditional_get(site_factory, make_ctx) -> None:
    """Discovering twice inserts nothing new, the second feed fetch is a 304, stored URLs are normalized."""
    site = site_factory()
    links = [site.url(f"/news/{i}?utm_source=rss") for i in range(3)]
    feed_url = site.add("/feed.xml", rss([{"title": f"T{i}", "link": l} for i, l in enumerate(links)]),
                        content_type="application/rss+xml", etag='"v1"')
    ctx = make_ctx()
    feed = Feed("Fake", feed_url, "tech")

    async def go() -> None:
        async with PoliteClient(ctx.settings) as client:
            await run_discover(ctx, client, (feed,))
            await run_discover(ctx, client, (feed,))

    asyncio.run(go())
    assert ctx.store.status_counts()["discovered"] == 3
    outcomes = [r["outcome"] for r in ctx.store.conn.execute("SELECT outcome FROM attempts ORDER BY id")]
    assert outcomes == ["ok", "not_modified"]
    stored = {r["url"] for r in ctx.store.conn.execute("SELECT url FROM articles")}
    assert all("utm_source" not in u and u.startswith("https://") for u in stored)


def test_same_article_in_two_feeds_is_one_row(site_factory, make_ctx) -> None:
    """Two feeds linking the same article (tracking params, fragment) produce a single row."""
    site = site_factory()
    link = site.url("/news/shared")
    f1 = site.add("/f1.xml", rss([{"title": "A", "link": link + "?utm_medium=f1"}]), content_type="application/rss+xml")
    f2 = site.add("/f2.xml", rss([{"title": "A", "link": link + "#top"}]), content_type="application/rss+xml")
    ctx = make_ctx()

    async def go() -> None:
        async with PoliteClient(ctx.settings) as client:
            await run_discover(ctx, client, (Feed("f1", f1, "tech"), Feed("f2", f2, "tech")))

    asyncio.run(go())
    assert ctx.store.status_counts()["discovered"] == 1


def test_fetch_writes_raw_layer(site_factory, make_ctx) -> None:
    """Fetched pages land byte-for-byte in the raw layer and rows move to `fetched`."""
    site = site_factory()
    page = article_html("Rates rise", ["Paragraph one about rates."])
    links = [site.add(f"/news/{i}", page) for i in range(3)]
    feed_url = site.add("/feed.xml", rss([{"title": f"T{i}", "link": l} for i, l in enumerate(links)]),
                        content_type="application/rss+xml")
    ctx = make_ctx()
    asyncio.run(_discover_and_fetch(ctx, [Feed("Fake", feed_url, "business")]))

    assert ctx.store.status_counts()["fetched"] == 3
    row = ctx.store.conn.execute("SELECT * FROM articles LIMIT 1").fetchone()
    assert read_raw(Path(ctx.settings.raw_dir), row["raw_path"]).decode() == page


def test_failing_host_goes_dead_without_blocking_others(site_factory, make_ctx) -> None:
    """Articles of an always-failing host go `dead` after max_attempts; the other host is fully fetched."""
    good, bad = site_factory(), site_factory()
    good_links = [good.add(f"/n/{i}", article_html("ok", ["text"])) for i in range(3)]
    bad_links = [bad.add(f"/n/{i}", "boom", status=503) for i in range(2)]
    feed_good = good.add("/feed.xml", rss([{"title": "g", "link": l} for l in good_links]),
                         content_type="application/rss+xml")
    feed_bad = bad.add("/feed.xml", rss([{"title": "b", "link": l} for l in bad_links]),
                       content_type="application/rss+xml")
    ctx = make_ctx(max_attempts=3)
    asyncio.run(_discover_and_fetch(ctx, [Feed("good", feed_good, "tech"), Feed("bad", feed_bad, "tech")]))

    counts = ctx.store.status_counts()
    assert counts["fetched"] == 3
    assert counts["dead"] == 2
    assert all(len(bad.hits_for(f"/n/{i}")) == 3 for i in range(2))  # exactly max_attempts tries each
    dead = ctx.store.conn.execute("SELECT dead_from, last_error FROM articles WHERE status = 'dead'").fetchall()
    assert {r["dead_from"] for r in dead} == {"discovered"}


def test_transient_failure_then_success(site_factory, make_ctx) -> None:
    """Two transient failures are retried, then the article is fetched."""
    site = site_factory()
    link = site.add("/n/1", article_html("ok", ["text"]), fail_first=2, fail_status=500)
    feed_url = site.add("/feed.xml", rss([{"title": "t", "link": link}]), content_type="application/rss+xml")
    ctx = make_ctx(max_attempts=5)
    asyncio.run(_discover_and_fetch(ctx, [Feed("f", feed_url, "tech")]))

    assert ctx.store.status_counts()["fetched"] == 1
    outcomes = [r["outcome"] for r in ctx.store.conn.execute(
        "SELECT outcome FROM attempts WHERE stage = 'fetch' ORDER BY id")]
    assert outcomes == ["retry", "retry", "ok"]


def test_permanent_error_uses_feed_summary_or_rejects(site_factory, make_ctx) -> None:
    """A 404 falls back to the RSS summary when long enough, otherwise is rejected; neither is retried."""
    site = site_factory()
    with_summary = site.url("/gone/1")
    without_summary = site.url("/gone/2")  # both 404 (no route)
    feed_url = site.add("/feed.xml", rss([
        {"title": "Markets wrap", "link": with_summary, "description": f"<p>{LONG_SUMMARY}</p>"},
        {"title": "Short", "link": without_summary, "description": "too short"},
    ]), content_type="application/rss+xml")
    ctx = make_ctx()
    asyncio.run(_discover_and_fetch(ctx, [Feed("f", feed_url, "business")]))

    rows = {r["source_url"]: r for r in ctx.store.conn.execute("SELECT * FROM articles")}
    assert rows[with_summary]["status"] == "extracted"
    assert rows[with_summary]["text_source"] == "feed_summary"
    assert rows[without_summary]["status"] == "rejected"
    assert rows[without_summary]["reject_reason"] == "http_4xx"
    assert len(site.hits_for("/gone/1")) == 1  # permanent: no retry


def test_robots_disallowed_article_is_never_fetched(site_factory, make_ctx) -> None:
    """A robots-disallowed article is rejected without any request to its page."""
    site = site_factory()
    site.add("/robots.txt", "User-agent: *\nDisallow: /private/\n", content_type="text/plain")
    link = site.add("/private/1", article_html("x", ["y"]))
    feed_url = site.add("/feed.xml", rss([{"title": "t", "link": link}]), content_type="application/rss+xml")
    ctx = make_ctx()
    asyncio.run(_discover_and_fetch(ctx, [Feed("f", feed_url, "tech")]))

    assert site.hits_for("/private/1") == []
    row = ctx.store.conn.execute("SELECT status, reject_reason FROM articles").fetchone()
    assert (row["status"], row["reject_reason"]) == ("rejected", "robots_disallow")


def test_retries_are_deferred_to_next_run_beyond_max_wait(site_factory, make_ctx) -> None:
    """A retry scheduled beyond max_wait is persisted and left for the next run."""
    site = site_factory()
    link = site.add("/n/1", "boom", status=500)
    feed_url = site.add("/feed.xml", rss([{"title": "t", "link": link}]), content_type="application/rss+xml")
    ctx = make_ctx(backoff_base_s=60, backoff_cap_s=60, max_wait_s=0.5, max_attempts=5)
    asyncio.run(_discover_and_fetch(ctx, [Feed("f", feed_url, "tech")]))

    row = ctx.store.conn.execute("SELECT status, attempts, next_attempt_at FROM articles").fetchone()
    assert row["status"] == "discovered"  # still queued: the retry is persisted for a later run
    assert row["attempts"] >= 1
    assert row["next_attempt_at"] > now_iso()


def test_failing_feed_is_recorded_and_does_not_block_other_feeds(site_factory, make_ctx) -> None:
    """A failing feed is recorded (status, failure count, attempt) while other feeds are still discovered."""
    good, bad = site_factory(), site_factory()
    link = good.add("/n/1", article_html("ok", ["text"]))
    feed_good = good.add("/feed.xml", rss([{"title": "g", "link": link}]), content_type="application/rss+xml")
    feed_bad = bad.add("/feed.xml", "boom", status=500)
    ctx = make_ctx()

    async def go() -> None:
        async with PoliteClient(ctx.settings) as client:
            await run_discover(ctx, client, (Feed("good", feed_good, "tech"), Feed("bad", feed_bad, "tech")))

    asyncio.run(go())
    assert ctx.store.status_counts()["discovered"] == 1
    bad_feed = ctx.store.conn.execute("SELECT * FROM feeds WHERE url = ?", (feed_bad,)).fetchone()
    assert (bad_feed["consecutive_failures"], bad_feed["last_status"]) == (1, 500)
    failed = ctx.store.conn.execute(
        "SELECT outcome, error_class, host FROM attempts_v WHERE stage = 'discover' AND outcome = 'failed'").fetchone()
    assert (failed["error_class"], failed["host"]) == ("http_5xx", bad.host)
