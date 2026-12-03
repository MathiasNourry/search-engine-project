"""Test helpers: fake web sites, RSS/HTML builders, fast settings.

No test touches the live internet. `FakeSite` is a local HTTP server standing for one news host
(its politeness key is `127.0.0.1:<port>`), with injectable faults: fixed status, failing the first
N requests, Retry-After, slow responses, ETag/304, arbitrary content types.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from email.utils import format_datetime
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from xml.sax.saxutils import escape



@dataclass
class Route:
    """What a fake site answers on one path, including injected faults."""
    body: bytes = b""
    status: int = 200
    content_type: str = "text/html; charset=utf-8"
    headers: dict[str, str] = field(default_factory=dict)
    delay_s: float = 0.0
    fail_first: int = 0
    fail_status: int = 500
    fail_headers: dict[str, str] = field(default_factory=dict)
    etag: str | None = None


@dataclass
class Hit:
    """One request received by a fake site: path, arrival time, headers."""
    path: str
    at: float
    headers: dict[str, str]


class FakeSite:
    """Local HTTP server standing for one news host (politeness key `127.0.0.1:<port>`)."""

    def __init__(self) -> None:
        """Start the server on a free port in a background thread."""
        self.routes: dict[str, Route] = {}
        self.hits: list[Hit] = []
        self._lock = threading.Lock()
        site = self

        class Handler(BaseHTTPRequestHandler):
            """Request handler serving the site's routes."""
            protocol_version = "HTTP/1.1"

            def do_GET(self) -> None:  # noqa: N802
                """Record the hit, then answer: 404, injected failure, 304 on a matching ETag, or the route."""
                path = urlsplit(self.path).path
                with site._lock:
                    site.hits.append(Hit(path, time.monotonic(), dict(self.headers)))
                    route = site.routes.get(path)
                    failing = route is not None and route.fail_first > 0
                    if failing:
                        route.fail_first -= 1
                if route is None:
                    return self._send(404, b"not found", "text/plain", {})
                if route.delay_s:
                    time.sleep(route.delay_s)
                if failing:
                    return self._send(route.fail_status, b"error", "text/plain", route.fail_headers)
                if route.etag and self.headers.get("If-None-Match") == route.etag:
                    return self._send(304, b"", route.content_type, {"ETag": route.etag})
                headers = dict(route.headers)
                if route.etag:
                    headers["ETag"] = route.etag
                return self._send(route.status, route.body, route.content_type, headers)

            def _send(self, status: int, body: bytes, ctype: str, headers: dict[str, str]) -> None:
                """Write a complete response, ignoring clients that already hung up."""
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", ctype)
                    self.send_header("Content-Length", str(len(body)))
                    for k, v in headers.items():
                        self.send_header(k, v)
                    self.end_headers()
                    if status != 304:
                        self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *args: object) -> None:
                """Silence the default stderr access log."""
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def host(self) -> str:
        """Politeness key of this site."""
        return f"127.0.0.1:{self.server.server_address[1]}"

    def url(self, path: str) -> str:
        """Absolute URL of `path` on this site."""
        return f"http://{self.host}{path}"

    def add(self, path: str, body: bytes | str = b"", **kwargs: object) -> str:
        """Register a route on `path` and return its URL."""
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.routes[path] = Route(body=body, **kwargs)  # type: ignore[arg-type]
        return self.url(path)

    def hits_for(self, path: str) -> list[Hit]:
        """Requests received on `path`, in arrival order."""
        return [h for h in self.hits if h.path == path]

    def close(self) -> None:
        """Stop the server and release its port."""
        self.server.shutdown()
        self.server.server_close()


def rss(items: list[dict[str, str]]) -> str:
    """RSS 2.0 document. Each item: title, link, and optional description / pub (datetime)."""
    parts = []
    for it in items:
        pub = it.get("pub") or format_datetime(datetime.now(UTC))
        desc = f"<description>{escape(it['description'])}</description>" if it.get("description") else ""
        parts.append(f"<item><title>{escape(it['title'])}</title><link>{escape(it['link'])}</link>"
                     f"{desc}<pubDate>{pub}</pubDate></item>")
    return ('<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>t</title>'
            f"<link>http://example.test</link><description>d</description>{''.join(parts)}</channel></rss>")


def article_html(title: str, paragraphs: list[str], canonical: str | None = None) -> str:
    """Minimal news page: nav, article with h1 and paragraphs, footer, optional canonical link."""
    canon = f'<link rel="canonical" href="{canonical}">' if canonical else ""
    body = "".join(f"<p>{p}</p>" for p in paragraphs)
    return (f"<!DOCTYPE html><html><head><title>{title}</title>{canon}</head><body>"
            f"<header><nav>Home | World | Business</nav></header><article><h1>{title}</h1>{body}</article>"
            f"<footer>Copyright</footer></body></html>")


FAST = dict(
    min_host_delay_s=0.05, connect_timeout_s=2.0, read_timeout_s=1.0, total_timeout_s=3.0,
    backoff_base_s=0.01, backoff_cap_s=0.05, max_wait_s=5.0, max_attempts=3, breaker_threshold=50,
)
