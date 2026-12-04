"""Shared pytest fixtures. No test touches the live internet (see helpers.FakeSite)."""

from __future__ import annotations

import random
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from newsearch.config import Settings
from newsearch.context import RunContext
from newsearch.storage.store import Store

from .helpers import FAST, FakeSite


@pytest.fixture
def site_factory() -> Iterator[Callable[[], FakeSite]]:
    """Factory of local fake sites, all shut down at the end of the test."""
    sites: list[FakeSite] = []

    def make() -> FakeSite:
        """Start a new fake site on a free port."""
        site = FakeSite()
        sites.append(site)
        return site

    yield make
    for s in sites:
        s.close()


@pytest.fixture
def make_ctx(tmp_path: Path) -> Iterator[Callable[..., RunContext]]:
    """Factory of RunContext on a temporary DB, with fast settings (FAST) and a seeded RNG."""
    stores: list[Store] = []

    def make(**overrides: object) -> RunContext:
        """Create a RunContext; keyword arguments override the settings."""
        settings = Settings(db_path=tmp_path / "t.db", raw_dir=tmp_path / "raw", log_dir=tmp_path / "logs",
                            results_dir=tmp_path / "results").with_overrides(**{**FAST, **overrides})
        store = Store(settings.db_path)
        stores.append(store)
        return RunContext(store=store, settings=settings, run_id=f"test-{len(stores)}", rng=random.Random(42))

    yield make
    for s in stores:
        s.close()
