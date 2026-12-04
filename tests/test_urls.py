import pytest

from newsearch.utils.urls import article_id, host_of, normalize_url


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("HTTP://WWW.Example.COM/News/Story", "https://www.example.com/News/Story"),
        ("https://example.com:443/a", "https://example.com/a"),
        ("http://example.com:80/a", "https://example.com/a"),
        ("https://example.com:8443/a", "https://example.com:8443/a"),
        ("https://example.com/a/", "https://example.com/a"),
        ("https://example.com/", "https://example.com/"),
        ("https://example.com", "https://example.com/"),
        ("https://example.com/a#comments", "https://example.com/a"),
        ("https://example.com/a?utm_source=rss&utm_medium=feed", "https://example.com/a"),
        ("https://example.com/a?at_medium=RSS&at_campaign=KARANGA", "https://example.com/a"),
        ("https://example.com/a?fbclid=x&id=3", "https://example.com/a?id=3"),
        ("https://example.com/a?b=2&a=1", "https://example.com/a?a=1&b=2"),
        ("https://example.com/amp/news/story", "https://example.com/news/story"),
        ("https://example.com/news/story/amp", "https://example.com/news/story"),
        ("https://example.com/news/story?amp=1", "https://example.com/news/story"),
        ("  https://example.com/a  ", "https://example.com/a"),
        ("https://user:pw@example.com/a", "https://example.com/a"),
    ],
)
def test_normalize_url(raw: str, expected: str) -> None:
    """Each normalization rule produces the expected canonical URL."""
    assert normalize_url(raw) == expected


def test_normalize_is_idempotent() -> None:
    """Normalizing an already normalized URL changes nothing."""
    url = "http://Example.com/x/?utm_campaign=a&q=1#frag"
    once = normalize_url(url)
    assert normalize_url(once) == once


@pytest.mark.parametrize("bad", ["ftp://example.com/a", "/relative/path", "mailto:a@b.c", "", "https://"])
def test_normalize_rejects_non_http(bad: str) -> None:
    """Non-http(s) or relative URLs are refused."""
    with pytest.raises(ValueError):
        normalize_url(bad)


def test_article_id_is_stable_across_tracking_variants() -> None:
    """Tracking and cosmetic variants of a URL share one article_id."""
    a = article_id("https://www.bbc.com/news/articles/c123?at_medium=RSS&at_campaign=rss")
    b = article_id("http://www.bbc.com/news/articles/c123/#top")
    assert a == b
    assert len(a) == 64


def test_article_id_differs_for_different_articles() -> None:
    """Different articles get different ids."""
    assert article_id("https://example.com/a") != article_id("https://example.com/b")


def test_host_of() -> None:
    """The politeness key drops default ports and keeps the others."""
    assert host_of("https://Feeds.BBCI.co.uk:443/news/rss.xml") == "feeds.bbci.co.uk"
    assert host_of("http://127.0.0.1:8081/feed") == "127.0.0.1:8081"
