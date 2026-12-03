"""URL normalization and article identity (DECISIONS §4).

`article_id = sha256(normalize(url))`: two feeds linking the same article with different tracking
parameters, fragments, scheme or AMP variants produce one id.
"""

from __future__ import annotations

import hashlib
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

# Exact parameter names (compared lowercase) that only carry tracking information.
TRACKING_PARAMS = frozenset(
    {
        "fbclid", "gclid", "dclid", "gclsrc", "msclkid", "yclid", "twclid", "igshid",
        "mc_cid", "mc_eid", "ocid", "cmpid", "cmp", "icid", "ns_mchannel", "ns_source",
        "ns_campaign", "ns_linkname", "ns_fee", "_ga", "_gl", "ref_src", "spm", "amp", "outputtype",
    }
)
# Parameter name prefixes that only carry tracking information (utm_*, BBC/AT Internet at_*).
TRACKING_PREFIXES = ("utm_", "at_", "pk_", "mtm_", "hsa_")

DEFAULT_PORTS = {"http": 80, "https": 443}


def _is_tracking(key: str) -> bool:
    """Whether a query parameter only carries tracking information."""
    k = key.lower()
    return k in TRACKING_PARAMS or k.startswith(TRACKING_PREFIXES)


def normalize_url(url: str) -> str:
    """Return the canonical string form of an article URL.

    Rules: lowercase scheme and host, force https, drop userinfo, default port and fragment,
    drop tracking parameters, sort the remaining ones, strip the trailing slash (except root),
    drop AMP path variants (`/amp/...` prefix or `/amp` suffix).
    Raises ValueError for anything that is not an absolute http(s) URL.
    """
    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower()
    if scheme not in DEFAULT_PORTS or not parts.hostname:
        raise ValueError(f"not an absolute http(s) URL: {url!r}")

    host = parts.hostname.lower().rstrip(".")
    port = parts.port
    netloc = host if port is None or port == DEFAULT_PORTS[scheme] else f"{host}:{port}"

    path = parts.path or "/"
    if path.startswith("/amp/"):
        path = path[len("/amp") :]
    if path.endswith("/amp"):
        path = path[: -len("/amp")] or "/"
    if len(path) > 1:
        path = path.rstrip("/") or "/"

    query_pairs = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if not _is_tracking(k)]
    query = urlencode(sorted(query_pairs))

    return urlunsplit(("https", netloc, path, query, ""))


def article_id(url: str) -> str:
    """sha256 hex digest of the normalized URL."""
    return hashlib.sha256(normalize_url(url).encode("utf-8")).hexdigest()


def host_of(url: str) -> str:
    """Politeness key: lowercase host, plus the port when it is not the scheme default.

    A non-default port is a different server, so it gets its own lane (this also lets tests
    simulate several hosts with local servers on different ports).
    """
    parts = urlsplit(url.strip())
    if not parts.hostname:
        raise ValueError(f"URL has no host: {url!r}")
    host = parts.hostname.lower().rstrip(".")
    port = parts.port
    if port is None or port == DEFAULT_PORTS.get(parts.scheme.lower()):
        return host
    return f"{host}:{port}"
