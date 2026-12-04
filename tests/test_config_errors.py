import random
from pathlib import Path

import pytest

from newsearch.config import Settings, load_config
from newsearch.utils.errors import StageError, backoff_delay, classify_http_status, decide_failure, parse_retry_after

CONFIG_DIR = Path(__file__).resolve().parents[1] / "bench" / "configs"


@pytest.mark.parametrize("name", ["feeds_5", "feeds_20"])
def test_shipped_configs_load(name: str) -> None:
    """The configs in bench/configs load and cover the five categories."""
    cfg = load_config(CONFIG_DIR / f"{name}.toml")
    assert cfg.name == name
    assert {f.category for f in cfg.feeds} == {"politics", "business", "tech", "health", "sport"}


def test_settings_overrides(tmp_path: Path) -> None:
    """A [settings] table overrides defaults with coerced types."""
    path = tmp_path / "c.toml"
    path.write_text(
        'name = "t"\n[settings]\nmin_host_delay_s = 2\nmax_attempts = 3\ndb_path = "x/y.db"\n'
        '[[feeds]]\nname = "a"\nurl = "https://a.test/rss"\ncategory = "tech"\n'
    )
    cfg = load_config(path)
    assert cfg.settings.min_host_delay_s == 2.0
    assert cfg.settings.max_attempts == 3
    assert cfg.settings.db_path == Path("x/y.db")


def test_unknown_setting_rejected(tmp_path: Path) -> None:
    """A typo in [settings] is an error, not silently ignored."""
    path = tmp_path / "c.toml"
    path.write_text('[settings]\nnope = 1\n[[feeds]]\nname = "a"\nurl = "https://a.test/rss"\ncategory = "tech"\n')
    with pytest.raises(ValueError, match="unknown settings"):
        load_config(path)


def test_unknown_category_rejected(tmp_path: Path) -> None:
    """A feed with a category outside the five is an error."""
    path = tmp_path / "c.toml"
    path.write_text('[[feeds]]\nname = "a"\nurl = "https://a.test/rss"\ncategory = "weather"\n')
    with pytest.raises(ValueError, match="unknown category"):
        load_config(path)


@pytest.mark.parametrize(
    ("status", "error_class", "transient"),
    [(500, "http_5xx", True), (503, "http_5xx", True), (429, "http_429", True), (408, "timeout", True),
     (404, "http_4xx", False), (410, "http_4xx", False), (403, "http_4xx", False)],
)
def test_classify_http_status(status: int, error_class: str, transient: bool) -> None:
    """HTTP statuses map to the right error class and transience."""
    err = classify_http_status(status)
    assert (err.error_class, err.transient, err.http_status) == (error_class, transient, status)


def test_parse_retry_after() -> None:
    """Retry-After in seconds is parsed; the HTTP-date form is ignored."""
    assert parse_retry_after("120") == 120.0
    assert parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT") is None
    assert parse_retry_after(None) is None


def test_backoff_is_bounded() -> None:
    """Backoff with full jitter stays within [0, min(cap, base * 2^(n-1))]."""
    rng = random.Random(0)
    for attempt in range(1, 20):
        delay = backoff_delay(attempt, 5.0, 300.0, rng)
        assert 0 <= delay <= min(300.0, 5.0 * 2 ** (attempt - 1))


def test_decide_failure_policy() -> None:
    """Permanent -> rejected, transient -> retry until max_attempts -> dead, Retry-After honoured."""
    s = Settings()
    kw = dict(max_attempts=s.max_attempts, backoff_base_s=s.backoff_base_s, backoff_cap_s=s.backoff_cap_s,
              rng=random.Random(1))
    transient = StageError("timeout", True)
    assert decide_failure(StageError("http_4xx", False), 0, **kw)[0] == "rejected"
    assert decide_failure(transient, 0, **kw)[0] == "retry"
    assert decide_failure(transient, s.max_attempts - 2, **kw)[0] == "retry"
    assert decide_failure(transient, s.max_attempts - 1, **kw)[0] == "dead"
    outcome, delay = decide_failure(StageError("http_429", True, retry_after_s=999), 0, **kw)
    assert outcome == "retry" and delay == 999
