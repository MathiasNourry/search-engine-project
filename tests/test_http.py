"""Politeness, robots.txt, error mapping and circuit breaker of the async client (DECISIONS §2, §6)."""

import asyncio
import time

import pytest

from newsearch.config import Settings
from newsearch.utils.errors import StageError
from newsearch.utils.http import PoliteClient, Skipped

from .helpers import FAST


def client(**overrides: object) -> PoliteClient:
    """PoliteClient with the fast test settings plus `overrides`."""
    return PoliteClient(Settings().with_overrides(**{**FAST, **overrides}))


def run(coro):  # noqa: ANN001, ANN201
    """Run a coroutine to completion."""
    return asyncio.run(coro)


def test_requests_to_one_host_are_spaced(site_factory) -> None:
    """Concurrent requests to one host start at least `min_host_delay_s` apart."""
    site = site_factory()
    urls = [site.add(f"/a{i}", "<p>x</p>") for i in range(4)]

    async def go() -> None:
        async with client(min_host_delay_s=0.2) as c:
            await asyncio.gather(*(c.get(u) for u in urls))

    run(go())
    starts = sorted(h.at for h in site.hits if h.path.startswith("/a"))
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    assert len(starts) == 4
    assert min(gaps) >= 0.18, gaps


def test_hosts_progress_in_parallel(site_factory) -> None:
    """Two hosts are fetched concurrently: total time stays well below the serial time."""
    a, b = site_factory(), site_factory()
    urls = [s.add(f"/p{i}", "<p>x</p>") for s in (a, b) for i in range(3)]

    async def go() -> float:
        async with client(min_host_delay_s=0.3) as c:
            t0 = time.monotonic()
            await asyncio.gather(*(c.get(u) for u in urls))
            return time.monotonic() - t0

    elapsed = run(go())
    # robots + 3 pages per host = 4 spaced requests -> ~0.9 s per host. Serial would be ~2.1 s.
    assert elapsed < 1.6, elapsed


def test_robots_disallow_and_crawl_delay(site_factory) -> None:
    """Disallowed paths are never requested, Crawl-delay widens the lane, robots.txt is fetched once."""
    site = site_factory()
    site.add("/robots.txt", "User-agent: *\nDisallow: /private\nCrawl-delay: 0.3\n", content_type="text/plain")
    ok_url = site.add("/public/a", "<p>ok</p>")
    blocked = site.add("/private/a", "<p>secret</p>")

    async def go() -> None:
        async with client() as c:
            await c.get(ok_url)
            with pytest.raises(StageError) as exc:
                await c.get(blocked)
            assert exc.value.error_class == "robots_disallow" and not exc.value.transient
            assert c.host_stats()[site.host]["delay_s"] == pytest.approx(0.3)

    run(go())
    assert site.hits_for("/private/a") == []
    assert len(site.hits_for("/robots.txt")) == 1  # cached


def test_robots_5xx_is_transient_not_a_rejection(site_factory) -> None:
    """An unreachable robots.txt raises a transient error and the page is not requested."""
    site = site_factory()
    site.add("/robots.txt", "boom", status=503, content_type="text/plain")
    url = site.add("/a", "<p>x</p>")

    async def go() -> StageError:
        async with client() as c:
            with pytest.raises(StageError) as exc:
                await c.get(url)
            return exc.value

    err = run(go())
    assert (err.error_class, err.transient) == ("robots_unavailable", True)
    assert site.hits_for("/a") == []


@pytest.mark.parametrize(
    ("route", "error_class", "transient"),
    [
        (dict(status=500), "http_5xx", True),
        (dict(status=404), "http_4xx", False),
        (dict(status=410), "http_4xx", False),
        (dict(content_type="application/pdf"), "not_html", False),
        (dict(body=b"x" * 5000), "too_large", False),
        (dict(delay_s=1.5), "timeout", True),
    ],
)
def test_error_mapping(site_factory, route: dict, error_class: str, transient: bool) -> None:
    """HTTP statuses and response problems map to the right error class and transience."""
    site = site_factory()
    body = route.pop("body", b"<p>x</p>")
    url = site.add("/a", body, **route)

    async def go() -> StageError:
        async with client(max_body_bytes=1000) as c:
            with pytest.raises(StageError) as exc:
                await c.get(url, html_only=True)
            return exc.value

    err = run(go())
    assert (err.error_class, err.transient) == (error_class, transient)


def test_connection_refused_is_transient() -> None:
    """A refused connection is a transient `connect` error."""
    async def go() -> StageError:
        async with client() as c:
            with pytest.raises(StageError) as exc:
                await c.get("http://127.0.0.1:9/a", check_robots=False)
            return exc.value

    err = run(go())
    assert (err.error_class, err.transient) == ("connect", True)


def test_retry_after_pushes_the_host_lane_back(site_factory) -> None:
    """After a 429 with Retry-After, the next request to that host waits at least that long."""
    site = site_factory()
    url = site.add("/a", "<p>x</p>", fail_first=1, fail_status=429, fail_headers={"Retry-After": "1"})

    async def go() -> None:
        async with client() as c:
            with pytest.raises(StageError) as exc:
                await c.get(url)
            assert exc.value.error_class == "http_429" and exc.value.retry_after_s == 1.0
            await c.get(url)

    run(go())
    first, second = site.hits_for("/a")
    assert second.at - first.at >= 0.95


def test_circuit_breaker_pauses_a_failing_host(site_factory) -> None:
    """Consecutive transient failures pause the host; later requests are skipped without being sent."""
    site = site_factory()
    urls = [site.add(f"/a{i}", "x", status=500) for i in range(6)]

    async def go() -> None:
        async with client(breaker_threshold=3) as c:
            for u in urls[:3]:
                with pytest.raises(StageError):
                    await c.get(u)
            assert site.host in c.paused_hosts
            with pytest.raises(Skipped):
                await c.get(urls[3])

    run(go())
    assert site.hits_for("/a3") == []


def test_conditional_get_returns_304(site_factory) -> None:
    """An If-None-Match carrying the current ETag gets a 304."""
    site = site_factory()
    url = site.add("/feed.xml", "<rss/>", content_type="application/rss+xml", etag='"v1"')

    async def go() -> tuple[int, int]:
        async with client() as c:
            first = await c.get(url)
            second = await c.get(url, headers={"If-None-Match": first.headers["etag"]})
            return first.status, second.status

    assert run(go()) == (200, 304)
