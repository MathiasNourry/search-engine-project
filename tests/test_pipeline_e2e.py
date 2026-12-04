"""End-to-end: feeds on local fake sites -> full pipeline -> search, plus re-run idempotence.

The deeper idempotence / crash / fault-tolerance suites come in the tests PR; this is the smoke test
proving the four stages fit together.
"""

import asyncio
import json
from pathlib import Path

from newsearch.cli import main
from newsearch.config import Config, Feed, Settings
from newsearch.pipeline.main import run_ingest
from newsearch.storage.store import Store

from .helpers import FAST, article_html, rss

FILLER = ("Reporters followed the story throughout the day and gathered reactions from several independent "
          "experts, who described the development as significant for the coming months.")

ARTICLES = {
    "rates": ("Central bank raises interest rates", [
        "The central bank raised its main interest rate by a quarter point on Thursday.",
        "Policymakers said inflation remained too high and that further increases were possible.",
        "Markets had largely expected the decision, and bond yields moved little after the announcement.",
    ]),
    "transfer": ("Club confirms record striker transfer", [
        "The club confirmed the signing of the striker for a record fee after a medical on Monday.",
        "The forward scored thirty goals last season and joins on a five-year contract.",
        "Supporters gathered outside the stadium as the announcement was made by the manager.",
    ]),
    "chip": ("New chip promises faster laptops", [
        "A chipmaker unveiled a new processor that it says doubles battery life in thin laptops.",
        "Independent benchmarks are not yet available, and shipments start in the spring.",
        "Analysts said the design could pressure rivals to cut prices before the holiday season.",
    ]),
}


# Pages long enough for a real extractor (trafilatura keeps ~250+ characters of main text).
ARTICLES = {slug: (title, [*paras, FILLER]) for slug, (title, paras) in ARTICLES.items()}


def build_sites(site_factory) -> tuple[list[Feed], dict[str, str]]:  # noqa: ANN001
    """Two fake hosts, two feeds, three articles and one syndicated copy; return feeds and links."""
    news, other = site_factory(), site_factory()
    links = {}
    for i, (slug, (title, paras)) in enumerate(ARTICLES.items()):
        site = news if i < 2 else other
        links[slug] = site.add(f"/a/{slug}", article_html(title, paras))
    # syndicated copy: same text on another URL -> content-hash duplicate
    links["rates-copy"] = other.add("/syndicated/rates", article_html(*ARTICLES["rates"]))
    feeds = [
        Feed("News", news.add("/feed.xml", rss([{"title": t, "link": links[s]} for s, (t, _) in list(ARTICLES.items())[:2]]),
                              content_type="application/rss+xml", etag='"n1"'), "business"),
        Feed("Other", other.add("/feed.xml", rss([{"title": ARTICLES["chip"][0], "link": links["chip"]},
                                                  {"title": "Rates (wire)", "link": links["rates-copy"]}]),
                                content_type="application/rss+xml"), "tech"),
    ]
    return feeds, links


def make_config(tmp_path: Path, feeds: list[Feed]) -> Config:
    """Config pointing at the fake feeds, with every path under tmp_path and fast settings."""
    settings = Settings(db_path=tmp_path / "e2e.db", raw_dir=tmp_path / "raw", log_dir=tmp_path / "logs",
                        results_dir=tmp_path / "results").with_overrides(**FAST, extract_workers=2, min_text_chars=100)
    return Config(name="e2e", feeds=tuple(feeds), settings=settings)


def test_full_pipeline_then_search(site_factory, tmp_path: Path, capsys) -> None:
    """A full run indexes 3 articles, flags the syndicated copy, and search serves it once."""
    feeds, links = build_sites(site_factory)
    config = make_config(tmp_path, feeds)

    summary = asyncio.run(run_ingest(config, log_level="WARNING"))
    assert summary["status"] == "completed"
    totals = summary["totals"]
    assert totals["by_status"]["indexed"] == 3
    assert totals["by_status"]["duplicate"] == 1
    assert totals["index_consistent"] is True
    assert summary["dedup"]["content_hash"] == 1
    assert len(summary["report_files"]) == 2 and all(Path(p).exists() for p in summary["report_files"])
    assert (tmp_path / "logs").glob("*.jsonl")

    assert main(["search", "interest rates", "--db", str(config.settings.db_path), "--json"]) == 0
    hits = json.loads(capsys.readouterr().out)
    assert hits[0]["link"] in (links["rates"], links["rates-copy"])
    assert hits[0]["title"] == "Central bank raises interest rates"
    assert len(hits) == 1  # the syndicated duplicate is not served twice

    assert main(["search", "striker", "--db", str(config.settings.db_path)]) == 0
    assert "Club confirms record striker transfer" in capsys.readouterr().out


def test_second_run_changes_nothing(site_factory, tmp_path: Path) -> None:
    """A second run fetches and extracts nothing, gets a 304, and leaves every count unchanged."""
    feeds, _ = build_sites(site_factory)
    config = make_config(tmp_path, feeds)
    first = asyncio.run(run_ingest(config, log_level="WARNING"))
    second = asyncio.run(run_ingest(config, log_level="WARNING"))

    assert second["totals"]["by_status"] == first["totals"]["by_status"]
    assert second["stages"]["fetch"]["attempts"] == 0
    assert second["stages"]["extract"]["attempts"] == 0
    assert second["discover"]["new_articles"] == 0
    assert second["discover"]["feeds_not_modified"] == 1  # the feed with an ETag answered 304
    store = Store(config.settings.db_path)
    try:
        assert store.fts_count() == store.status_counts()["indexed"]
        assert store.conn.execute("SELECT COUNT(*) FROM runs WHERE status = 'completed'").fetchone()[0] == 2
    finally:
        store.close()


def test_stage_replay(site_factory, tmp_path: Path) -> None:
    """discover+fetch then extract+index from the raw layer gives the same result as a full run."""
    feeds, _ = build_sites(site_factory)
    config = make_config(tmp_path, feeds)
    asyncio.run(run_ingest(config, stages=["discover", "fetch"], log_level="WARNING"))
    store = Store(config.settings.db_path)
    assert store.status_counts()["fetched"] == 4
    store.close()
    # extract + index from the raw layer only: no network needed
    summary = asyncio.run(run_ingest(config, stages=["extract", "index"], log_level="WARNING"))
    assert summary["totals"]["by_status"]["indexed"] == 3
    assert summary["stages"]["discover"]["attempts"] == 0 and summary["stages"]["fetch"]["attempts"] == 0


def test_cli_stats_and_requeue(site_factory, tmp_path: Path, capsys) -> None:
    """`stats` reports a consistent index and `requeue` runs on an empty dead set."""
    feeds, _ = build_sites(site_factory)
    config = make_config(tmp_path, feeds)
    asyncio.run(run_ingest(config, log_level="WARNING"))
    db = str(config.settings.db_path)
    assert main(["stats", "--db", db]) == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["index_consistent"] is True and stats["articles_by_status"]["indexed"] == 3
    assert main(["requeue", "--status", "dead", "--db", db]) == 0
    assert "requeued 0" in capsys.readouterr().out


def test_read_commands_never_create_a_database(tmp_path: Path, capsys) -> None:
    """search, stats and requeue on a missing database exit with 2 and create nothing."""
    db = tmp_path / "missing.db"
    for argv in (["search", "x"], ["stats"], ["requeue", "--status", "dead"]):
        assert main([*argv, "--db", str(db)]) == 2
        assert "no database" in capsys.readouterr().err
    assert not db.exists()
