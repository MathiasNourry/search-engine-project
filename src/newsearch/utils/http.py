"""Polite async HTTP client (DECISIONS §2, §6).

- One *lane* per host (`host[:port]`): requests to a host are serialized and spaced by
  max(min_host_delay_s, Crawl-delay). Different hosts run in parallel, capped by `max_in_flight`.
- robots.txt fetched once per host (cached, TTL), parsed with protego.
- Retry-After on 429/503 pushes the host lane back.
- Circuit breaker: `breaker_threshold` consecutive transient failures pause the host for the run.
- Timeouts: connect/read per request + a total deadline; bodies capped at `max_body_bytes`.
Every failure surfaces as a `StageError`; a paused host or a stopping run raises `Skipped`.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import httpx
from protego import Protego

from newsearch.config import Settings
from newsearch.utils.errors import StageError, classify_http_status, parse_retry_after
from newsearch.monitoring.logs import get_logger
from newsearch.utils.urls import host_of

log = get_logger("http")

ROBOTS_TOKEN = "newsearch-bot"
HTML_TYPES = ("text/html", "application/xhtml+xml")
ROBOTS_UNAVAILABLE_TTL_S = 30.0
MAX_RETRY_AFTER_S = 300.0  # ceiling on a server-requested pause


class Skipped(Exception):
    """The request was not attempted (host paused or run stopping). Not counted as an attempt."""


@dataclass
class FetchResult:
    """A 2xx/304 response: final URL, status, headers, decoded body and request time."""
    url: str
    status: int
    headers: httpx.Headers
    body: bytes
    elapsed_ms: float


@dataclass
class _Lane:
    """Per-host politeness state: serialization lock, next allowed start, delay and circuit-breaker counters."""
    delay_s: float
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    next_allowed: float = 0.0
    consecutive_failures: int = 0
    paused: bool = False
    requests: int = 0


@dataclass
class _Robots:
    """Cached robots.txt verdict for one host: parsed rules, allow-all, or unavailable."""
    parser: Protego | None
    allow_all: bool
    unavailable: bool
    fetched_at: float

    def can_fetch(self, url: str) -> bool:
        """True if robots.txt lets `newsearch-bot` fetch `url`."""
        if self.allow_all or self.parser is None:
            return True
        return bool(self.parser.can_fetch(url, ROBOTS_TOKEN))


class PoliteClient:
    """Async HTTP client enforcing per-host politeness, robots.txt, timeouts, size cap and the circuit breaker."""

    def __init__(
        self,
        settings: Settings,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        """Build the httpx client and empty per-host state; `transport`, `clock` and `sleep` are test seams."""
        self.settings = settings
        self.stopping = False
        self._clock = clock
        self._sleep = sleep
        self._client = httpx.AsyncClient(
            headers={"User-Agent": settings.user_agent},
            timeout=httpx.Timeout(
                connect=settings.connect_timeout_s, read=settings.read_timeout_s,
                write=settings.read_timeout_s, pool=settings.total_timeout_s,
            ),
            follow_redirects=True,
            max_redirects=5,
            transport=transport,
        )
        self._lanes: dict[str, _Lane] = {}
        self._robots: dict[str, _Robots] = {}
        self._robots_locks: dict[str, asyncio.Lock] = {}
        self._slots = asyncio.Semaphore(settings.max_in_flight)

    async def __aenter__(self) -> PoliteClient:
        """Use the client as an async context manager."""
        return self

    async def __aexit__(self, *exc: object) -> None:
        """Close the client when leaving the context."""
        await self.aclose()

    async def aclose(self) -> None:
        """Close the underlying httpx client and its pooled connections."""
        await self._client.aclose()

    # ------------------------------------------------------------------ introspection
    @property
    def paused_hosts(self) -> frozenset[str]:
        """Hosts paused by the circuit breaker for the rest of the run."""
        return frozenset(h for h, lane in self._lanes.items() if lane.paused)

    def host_stats(self) -> dict[str, dict[str, object]]:
        """Per-host request count, effective delay and pause flag, for the run report."""
        return {h: {"requests": l.requests, "delay_s": l.delay_s, "paused": l.paused} for h, l in self._lanes.items()}

    def _lane(self, host: str) -> _Lane:
        """Return the lane of `host`, creating it with the default delay on first use."""
        lane = self._lanes.get(host)
        if lane is None:
            lane = self._lanes[host] = _Lane(delay_s=self.settings.min_host_delay_s)
        return lane

    # ------------------------------------------------------------------ public API
    async def get(
        self, url: str, *, headers: dict[str, str] | None = None, html_only: bool = False, check_robots: bool = True
    ) -> FetchResult:
        """GET `url` politely: robots.txt check, host lane, error mapping and circuit-breaker bookkeeping."""
        host = host_of(url)
        lane = self._lane(host)
        if lane.paused or self.stopping:
            raise Skipped(host)
        try:
            if check_robots:
                robots = await self._robots_for(url, host, lane)
                if not robots.can_fetch(url):
                    raise StageError("robots_disallow", False, url)
            result = await self._request(host, lane, url, headers or {}, html_only)
        except StageError as err:
            if err.transient:
                self._record_failure(host, lane)
            else:
                lane.consecutive_failures = 0  # the host answered
            raise
        lane.consecutive_failures = 0
        return result

    # ------------------------------------------------------------------ internals
    def _record_failure(self, host: str, lane: _Lane) -> None:
        """Count a transient failure on the host and pause it once the breaker threshold is reached."""
        lane.consecutive_failures += 1
        if not lane.paused and lane.consecutive_failures >= self.settings.breaker_threshold:
            lane.paused = True
            log.warning("host.paused", extra={"host": host, "consecutive_failures": lane.consecutive_failures})

    async def _robots_for(self, url: str, host: str, lane: _Lane) -> _Robots:
        """Robots verdict for the host, loaded once under a per-host lock when missing or stale."""
        ttl = self.settings.robots_ttl_s
        cached = self._robots.get(host)
        if cached is not None and self._fresh(cached, ttl):
            if cached.unavailable:
                raise StageError("robots_unavailable", True, "robots.txt unreachable (cached)")
            return cached
        lock = self._robots_locks.setdefault(host, asyncio.Lock())
        async with lock:
            cached = self._robots.get(host)
            if cached is None or not self._fresh(cached, ttl):
                cached = await self._load_robots(url, host, lane)
                self._robots[host] = cached
        if cached.unavailable:
            raise StageError("robots_unavailable", True, "robots.txt unreachable")
        return cached

    def _fresh(self, robots: _Robots, ttl: float) -> bool:
        """Whether a cached robots entry is still valid (short TTL when robots.txt was unavailable)."""
        limit = ROBOTS_UNAVAILABLE_TTL_S if robots.unavailable else ttl
        return self._clock() - robots.fetched_at < limit

    async def _load_robots(self, url: str, host: str, lane: _Lane) -> _Robots:
        """Fetch and parse robots.txt: 4xx means allow all, 5xx/unreachable means unavailable (transient)."""
        parts = urlsplit(url)
        robots_url = f"{parts.scheme}://{parts.netloc}/robots.txt"
        now = self._clock()
        try:
            res = await self._request(host, lane, robots_url, {}, html_only=False)
        except StageError as err:
            if err.http_status is not None and 400 <= err.http_status < 500 and err.http_status != 429:
                log.info("robots.absent", extra={"host": host, "http_status": err.http_status})
                return _Robots(None, allow_all=True, unavailable=False, fetched_at=now)
            if err.transient:
                # RFC 9309: unreachable robots.txt = full disallow. We do not reject the article:
                # the error is transient, the article is retried later.
                log.warning("robots.unavailable", extra={"host": host, "error": str(err)})
                return _Robots(None, allow_all=False, unavailable=True, fetched_at=now)
            return _Robots(None, allow_all=True, unavailable=False, fetched_at=now)

        parser = Protego.parse(res.body.decode("utf-8", errors="replace"))
        crawl_delay = parser.crawl_delay(ROBOTS_TOKEN)
        if crawl_delay:
            lane.delay_s = max(self.settings.min_host_delay_s, float(crawl_delay))
        log.info("robots.loaded", extra={"host": host, "crawl_delay": crawl_delay, "lane_delay_s": lane.delay_s})
        return _Robots(parser, allow_all=False, unavailable=False, fetched_at=now)

    async def _request(self, host: str, lane: _Lane, url: str, headers: dict[str, str], html_only: bool) -> FetchResult:
        """Wait for the host lane, take a global slot, then run the request under the total deadline."""
        async with lane.lock:
            if lane.paused or self.stopping:
                raise Skipped(host)
            wait = lane.next_allowed - self._clock()
            if wait > 0:
                await self._sleep(wait)
            async with self._slots:
                start = self._clock()
                lane.next_allowed = start + lane.delay_s
                lane.requests += 1
                try:
                    async with asyncio.timeout(self.settings.total_timeout_s):
                        return await self._do(url, headers, html_only, start)
                except TimeoutError:
                    raise StageError("timeout", True, f"total deadline {self.settings.total_timeout_s}s") from None
                except StageError as err:
                    if err.retry_after_s:
                        pause = min(err.retry_after_s, MAX_RETRY_AFTER_S)
                        lane.next_allowed = max(lane.next_allowed, self._clock() + pause)
                    raise

    async def _do(self, url: str, headers: dict[str, str], html_only: bool, start: float) -> FetchResult:
        """Stream one GET, enforce content type and size cap, and map HTTP/transport errors to StageError."""
        max_bytes = self.settings.max_body_bytes
        try:
            async with self._client.stream("GET", url, headers=headers) as resp:
                status = resp.status_code
                if status == 304:
                    body = b""
                elif 200 <= status < 300:
                    ctype = resp.headers.get("content-type", "").lower()
                    if html_only and ctype and not any(t in ctype for t in HTML_TYPES):
                        raise StageError("not_html", False, ctype, status)
                    declared = resp.headers.get("content-length", "")
                    if declared.isdigit() and int(declared) > max_bytes:
                        raise StageError("too_large", False, f"content-length {declared}", status)
                    chunks: list[bytes] = []
                    size = 0
                    async for chunk in resp.aiter_bytes():
                        size += len(chunk)
                        if size > max_bytes:
                            raise StageError("too_large", False, f"more than {max_bytes} bytes", status)
                        chunks.append(chunk)
                    body = b"".join(chunks)
                else:
                    raise classify_http_status(status, parse_retry_after(resp.headers.get("retry-after")), str(resp.url))
                return FetchResult(str(resp.url), status, resp.headers, body, (self._clock() - start) * 1000)
        except httpx.TimeoutException as exc:
            raise StageError("timeout", True, type(exc).__name__) from None
        except (httpx.TooManyRedirects, httpx.UnsupportedProtocol, httpx.InvalidURL) as exc:
            raise StageError("bad_url", False, f"{type(exc).__name__}: {exc}") from None
        except httpx.HTTPError as exc:
            raise StageError("connect", True, f"{type(exc).__name__}: {exc}") from None
