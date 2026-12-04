"""Stage `discover`: feeds -> `discovered` articles (DECISIONS §1, §3).

Feeds are fetched concurrently (one lane per host) with conditional GET. Feed failures are not
retried within the run: the next run tries again, and `feeds.consecutive_failures` tracks health.
"""

from __future__ import annotations

import asyncio
import html
import io
import re
import time
from urllib.parse import urljoin

import feedparser

from newsearch.config import Feed
from newsearch.context import RunContext
from newsearch.utils.errors import StageError
from newsearch.utils.http import PoliteClient, Skipped
from newsearch.monitoring.logs import get_logger
from newsearch.utils.urls import article_id, host_of, normalize_url
from newsearch.utils.util import from_struct_time, now_iso

log = get_logger("discover")

_TAGS = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def html_to_text(fragment: str | None) -> str | None:
    """Strip tags and entities from an RSS HTML fragment and collapse whitespace (None if empty)."""
    if not fragment:
        return None
    text = _WS.sub(" ", html.unescape(_TAGS.sub(" ", fragment))).strip()
    return text or None


def _entry_summary(entry: dict) -> str | None:
    """Text for the feed-summary fallback: the longest `content:encoded` value, else `description`."""
    content = entry.get("content")
    if content:
        values = [c.get("value", "") for c in content if c.get("value")]
        if values:
            return html_to_text(max(values, key=len))
    return html_to_text(entry.get("summary"))


async def run_discover(ctx: RunContext, client: PoliteClient, feeds: tuple[Feed, ...]) -> None:
    """Fetch and parse every configured feed concurrently (same-host feeds are serialized by the client lanes)."""
    await asyncio.gather(*(discover_feed(ctx, client, feed) for feed in feeds))


async def discover_feed(ctx: RunContext, client: PoliteClient, feed: Feed) -> None:
    """Conditional GET on one feed, then upsert its entries as `discovered` articles in one transaction."""
    store = ctx.store
    with store.tx():
        feed_id = store.upsert_feed(feed)
    state = store.get_feed(feed_id)
    headers: dict[str, str] = {}
    if state["etag"]:
        headers["If-None-Match"] = state["etag"]
    if state["last_modified"]:
        headers["If-Modified-Since"] = state["last_modified"]

    host = host_of(feed.url)
    started_at, t0 = now_iso(), time.perf_counter()
    try:
        res = await client.get(feed.url, headers=headers)
        if res.status != 304:
            parsed = feedparser.parse(io.BytesIO(res.body),
                                      response_headers={"content-type": res.headers.get("content-type", "")})
            if parsed.bozo and not parsed.entries:
                raise StageError("parse_error", False, f"unparseable feed: {parsed.get('bozo_exception')!r}", res.status)
    except Skipped:
        with store.tx():
            store.log_attempt(run_id=ctx.run_id, stage="discover", outcome="skipped", started_at=started_at,
                              feed_id=feed_id)
        return
    except StageError as err:
        with store.tx():
            store.record_feed_failure(feed_id, http_status=err.http_status, error=str(err), now=now_iso())
            store.log_attempt(run_id=ctx.run_id, stage="discover", outcome="failed", started_at=started_at,
                              duration_ms=(time.perf_counter() - t0) * 1000, feed_id=feed_id,
                              error_class=err.error_class, http_status=err.http_status)
        ctx.after_commit()
        log.warning("discover.failed", extra={"stage": "discover", "feed": feed.name, "host": host,
                                              "error_class": err.error_class, "error": str(err)})
        return

    duration_ms = (time.perf_counter() - t0) * 1000
    etag, last_modified = res.headers.get("etag"), res.headers.get("last-modified")
    if res.status == 304:
        with store.tx():
            store.record_feed_success(feed_id, http_status=304, etag=etag, last_modified=last_modified, now=now_iso())
            store.log_attempt(run_id=ctx.run_id, stage="discover", outcome="not_modified", started_at=started_at,
                              duration_ms=duration_ms, feed_id=feed_id, http_status=304)
        ctx.after_commit()
        log.info("discover.not_modified", extra={"stage": "discover", "feed": feed.name, "host": host})
        return

    new = seen = invalid = 0
    now = now_iso()
    with store.tx():
        for entry in parsed.entries:
            link = entry.get("link")
            if not link:
                invalid += 1
                continue
            link = urljoin(res.url, link.strip())
            try:
                url = normalize_url(link)
                aid, art_host = article_id(link), host_of(link)
            except ValueError:
                invalid += 1
                continue
            published = from_struct_time(entry.get("published_parsed") or entry.get("updated_parsed"))
            inserted = store.insert_discovered(
                article_id=aid, url=url, source_url=link, host=art_host, feed_id=feed_id, category=feed.category,
                title=html_to_text(entry.get("title")), feed_summary=_entry_summary(entry),
                published_at=published, published_at_source="rss" if published else None, now=now,
            )
            new += inserted
            seen += not inserted
        store.record_feed_success(feed_id, http_status=res.status, etag=etag, last_modified=last_modified, now=now)
        store.log_attempt(run_id=ctx.run_id, stage="discover", outcome="ok", started_at=started_at,
                          duration_ms=duration_ms, feed_id=feed_id, http_status=res.status,
                          nbytes=len(res.body))
    ctx.after_commit()
    ctx.counters.update({"discover.entries": len(parsed.entries), "discover.new": new,
                         "discover.already_known": seen, "discover.invalid": invalid})
    log.info("discover.ok", extra={"stage": "discover", "feed": feed.name, "host": host, "entries": len(parsed.entries),
                                   "new": new, "already_known": seen, "invalid": invalid})
