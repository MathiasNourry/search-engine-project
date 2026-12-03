"""TOML configuration: one file = one feed list + optional settings overrides (DECISIONS §1, §13).

```toml
name = "feeds_20"

[settings]           # optional, any field of Settings
min_host_delay_s = 1.0

[[feeds]]
name = "BBC World"
url = "https://feeds.bbci.co.uk/news/world/rss.xml"
category = "politics"
```
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field, fields, replace
from pathlib import Path

CATEGORIES = frozenset({"politics", "business", "tech", "health", "sport"})


@dataclass(frozen=True)
class Settings:
    """Every tunable of the pipeline, with the MVP defaults; overridable per config file."""

    # Storage
    db_path: Path = Path("data/newsearch.db")
    raw_dir: Path = Path("data/raw")
    log_dir: Path = Path("data/logs")
    results_dir: Path = Path("bench/results")
    # Politeness (§2)
    user_agent: str = "newsearch-bot/0.1 (+https://github.com/MathiasNourry/search-engine-project)"
    min_host_delay_s: float = 1.0
    max_in_flight: int = 16
    robots_ttl_s: float = 86_400.0
    # Timeouts and limits (§6)
    connect_timeout_s: float = 5.0
    read_timeout_s: float = 10.0
    total_timeout_s: float = 20.0
    max_body_bytes: int = 5_000_000
    # Retries (§6)
    max_attempts: int = 5
    backoff_base_s: float = 5.0
    backoff_cap_s: float = 300.0
    breaker_threshold: int = 5
    max_wait_s: float = 60.0
    # Extraction (§10)
    extract_workers: int = 4
    extract_timeout_s: float = 10.0
    min_text_chars: int = 200
    batch_size: int = 200
    # Ranking (§9)
    title_weight: float = 5.0
    body_weight: float = 1.0
    recency_floor: float = 0.5
    half_life_hours: float = 48.0

    def with_overrides(self, **overrides: object) -> Settings:
        """Copy with the given fields replaced (None values are ignored)."""
        return replace(self, **{k: v for k, v in overrides.items() if v is not None})


@dataclass(frozen=True)
class Feed:
    """One RSS feed of a config: display name, URL, category."""
    name: str
    url: str
    category: str


@dataclass(frozen=True)
class Config:
    """A loaded config file: name, feeds and effective settings."""
    name: str
    feeds: tuple[Feed, ...]
    settings: Settings = field(default_factory=Settings)
    path: Path | None = None


_PATH_FIELDS = {f.name for f in fields(Settings) if f.type in ("Path", Path)}
_SETTING_TYPES = {f.name: f.type for f in fields(Settings)}


def _coerce_settings(raw: dict[str, object]) -> Settings:
    """Build Settings from a TOML table, rejecting unknown keys and coercing paths and numbers."""
    unknown = set(raw) - set(_SETTING_TYPES)
    if unknown:
        raise ValueError(f"unknown settings: {sorted(unknown)}")
    values: dict[str, object] = {}
    for key, value in raw.items():
        if key in _PATH_FIELDS:
            values[key] = Path(str(value))
        elif _SETTING_TYPES[key] in ("float", float):
            values[key] = float(value)  # type: ignore[arg-type]
        elif _SETTING_TYPES[key] in ("int", int):
            values[key] = int(value)  # type: ignore[arg-type]
        else:
            values[key] = value
    return Settings(**values)  # type: ignore[arg-type]


def load_config(path: str | Path) -> Config:
    """Load and validate a config TOML (feeds required, known categories, no duplicate URLs)."""
    path = Path(path)
    with path.open("rb") as fh:
        data = tomllib.load(fh)

    feeds: list[Feed] = []
    seen: set[str] = set()
    for i, raw in enumerate(data.get("feeds", [])):
        try:
            feed = Feed(name=str(raw["name"]), url=str(raw["url"]), category=str(raw["category"]).lower())
        except KeyError as exc:
            raise ValueError(f"{path}: feed #{i} is missing {exc}") from None
        if feed.category not in CATEGORIES:
            raise ValueError(f"{path}: feed {feed.name!r} has unknown category {feed.category!r}")
        if feed.url in seen:
            raise ValueError(f"{path}: duplicate feed url {feed.url}")
        seen.add(feed.url)
        feeds.append(feed)
    if not feeds:
        raise ValueError(f"{path}: no [[feeds]] declared")

    return Config(
        name=str(data.get("name", path.stem)),
        feeds=tuple(feeds),
        settings=_coerce_settings(dict(data.get("settings", {}))),
        path=path,
    )
