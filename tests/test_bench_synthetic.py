"""B2 synthetic benchmark: copy generation, perturbation, and full runs in both modes (DECISIONS §13)."""

import asyncio
import json
from pathlib import Path

import pytest

from newsearch.benchmark.synthetic import (
    copy_token, parse_factor, perturb_html, perturb_text, run_synthetic_bench, synthetic_url,
)
from newsearch.cli import main
from newsearch.pipeline.main import run_ingest
from newsearch.utils.urls import article_id

from .test_pipeline_e2e import build_sites, make_config


@pytest.fixture
def seed(site_factory, tmp_path: Path):  # noqa: ANN201
    """A real seed corpus: the e2e fake sites ingested by the real pipeline (3 indexed + 1 duplicate)."""
    feeds, _ = build_sites(site_factory)
    config = make_config(tmp_path / "seed", feeds)
    summary = asyncio.run(run_ingest(config, log_level="WARNING"))
    assert summary["totals"]["by_status"]["indexed"] == 3
    return config.settings


@pytest.mark.parametrize(("value", "expected"), [("x10", 10), ("X3", 3), ("100", 100), (" x1 ", 1)])
def test_parse_factor(value: str, expected: int) -> None:
    """Factors accept the `xN` and `N` forms."""
    assert parse_factor(value) == expected


@pytest.mark.parametrize("value", ["x0", "0", "abc", "x-2", "x1.5", ""])
def test_parse_factor_rejects_invalid(value: str) -> None:
    """Zero, negative, fractional or non-numeric factors are refused."""
    with pytest.raises(ValueError):
        parse_factor(value)


def test_copies_get_distinct_ids() -> None:
    """Each copy URL survives normalization with its own article_id."""
    ids = {article_id(synthetic_url("https://news.test/a?id=1", k)) for k in range(5)}
    ids.add(article_id("https://news.test/a?id=1"))
    assert len(ids) == 6


def test_perturb_html_removes_canonical_hints_and_marks_paragraphs() -> None:
    """Canonical / og:url / twitter:url / base are dropped, every paragraph gets the copy token."""
    html = (b'<html><head><link rel="canonical" href="https://x.test/a"><base href="https://x.test/">'
            b'<meta property="og:url" content="https://x.test/a"><meta name="twitter:url" content="u"></head>'
            b'<body><p>One.</p><p class="lead">Two.</p><pre>keep</pre></body></html>')
    out = perturb_html(html, copy_token(7))
    assert b"canonical" not in out and b"og:url" not in out and b"twitter:url" not in out and b"<base" not in out
    assert out.count(b"nsyn7x ") == 2
    assert b"<pre>keep</pre>" in out


def test_perturb_text_marks_every_non_empty_line() -> None:
    """Text perturbation prefixes each paragraph line, leaving blank lines alone."""
    assert perturb_text("a\n\nb", "nsyn1x") == "nsyn1x a\n\nnsyn1x b"


def test_synthetic_extract_mode_end_to_end(seed, tmp_path: Path) -> None:
    """x1 and x3 replay through the real extract + index: every copy indexed, no duplicates, report written."""
    report = asyncio.run(run_synthetic_bench(
        [1, 3], seed_db=seed.db_path, seed_raw_dir=seed.raw_dir, settings=seed, mode="extract",
        work_root=tmp_path / "work", repeat=2, results_dir=tmp_path / "results",
    ))
    assert report["seed"]["articles"] == 3
    by_factor = {r["factor"]: r for r in report["results"]}
    for factor in (1, 3):
        r = by_factor[factor]
        assert r["articles"] == r["indexed"] == 3 * factor
        assert (r["duplicate"], r["rejected"], r["dead"]) == (0, 0, 0)
        assert r["index_consistent"] is True
        assert r["extract_per_s"] and r["index_per_s"] and r["capacity_articles_per_day"]
        assert r["raw_bytes"] > 0 and r["db_bytes"] > 0
        assert r["search"]["runs"] == 2 * r["search"]["queries"] and r["search"]["ms_p50"] is not None
    assert all(Path(p).exists() for p in report["report_files"])
    assert not (tmp_path / "work" / "x1").exists()  # cleaned up without --keep
    assert "| x3 | 9 | 9 |" in Path(report["report_files"][1]).read_text()


def test_synthetic_skip_extract_mode_keeps_work_dir(seed, tmp_path: Path) -> None:
    """skip-extract writes documents directly and runs only index; --keep leaves the database."""
    report = asyncio.run(run_synthetic_bench(
        [4], seed_db=seed.db_path, seed_raw_dir=seed.raw_dir, settings=seed, mode="skip-extract",
        work_root=tmp_path / "work", keep=True, repeat=1, results_dir=tmp_path / "results",
    ))
    r = report["results"][0]
    assert r["articles"] == r["indexed"] == 12
    assert r["extract_per_s"] is None and r["raw_bytes"] == 0
    assert (tmp_path / "work" / "x4" / "newsearch.db").exists()


def test_bench_cli(seed, tmp_path: Path, capsys) -> None:
    """`newsearch bench --synthetic x2` prints a summary per factor and writes the report."""
    code = main(["bench", "--synthetic", "x2", "--seed-db", str(seed.db_path), "--seed-raw-dir", str(seed.raw_dir),
                 "--work-dir", str(tmp_path / "work"), "--results-dir", str(tmp_path / "results"), "--repeat", "1"])
    assert code == 0
    out = json.loads(capsys.readouterr().out)
    assert out["results"][0]["factor"] == 2 and out["results"][0]["indexed"] == 6
    assert len(out["report_files"]) == 2


def test_bench_without_seed_database(tmp_path: Path, capsys) -> None:
    """A missing seed database is a clear error (exit 2), not a traceback."""
    assert main(["bench", "--synthetic", "x1", "--seed-db", str(tmp_path / "none.db")]) == 2
    assert "run `newsearch ingest` first" in capsys.readouterr().err
