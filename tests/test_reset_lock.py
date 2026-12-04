"""`reset` command and the database lock that keeps it (and a second ingest) away from a running ingest."""

import asyncio
from pathlib import Path

import pytest

from newsearch.cli import main
from newsearch.config import Config, Feed, Settings
from newsearch.pipeline.main import run_ingest
from newsearch.storage.lock import DatabaseBusy, exclusive, lock_path
from newsearch.storage.store import Store


def make_storage(tmp_path: Path) -> tuple[Path, Path]:
    """A database with its -wal/-shm companions and a raw layer holding one file."""
    db = tmp_path / "data" / "t.db"
    Store(db).close()
    for suffix in ("-wal", "-shm"):
        Path(f"{db}{suffix}").write_bytes(b"x")
    raw = tmp_path / "data" / "raw"
    (raw / "ab").mkdir(parents=True)
    (raw / "ab" / "ab12.html.gz").write_bytes(b"x")
    return db, raw


def test_lock_is_exclusive_and_reusable(tmp_path: Path) -> None:
    """A held lock cannot be taken a second time; once released it can."""
    db = tmp_path / "t.db"
    with exclusive(db):
        with pytest.raises(DatabaseBusy):
            with exclusive(db):
                pass
    with exclusive(db):
        pass


def test_reset_deletes_db_files_and_keeps_raw(tmp_path: Path, capsys) -> None:
    """Without --with-raw: database, -wal and -shm are deleted; the raw layer is kept."""
    db, raw = make_storage(tmp_path)
    assert main(["reset", "--db", str(db), "--raw-dir", str(raw), "--yes"]) == 0
    assert not db.exists() and not Path(f"{db}-wal").exists() and not Path(f"{db}-shm").exists()
    assert not lock_path(db).exists()
    assert (raw / "ab" / "ab12.html.gz").exists()
    assert "deleted" in capsys.readouterr().out


def test_reset_with_raw_deletes_the_raw_layer(tmp_path: Path) -> None:
    """--with-raw also deletes the raw layer."""
    db, raw = make_storage(tmp_path)
    assert main(["reset", "--db", str(db), "--raw-dir", str(raw), "--with-raw", "-y"]) == 0
    assert not db.exists() and not raw.exists()


def test_reset_nothing_to_delete(tmp_path: Path, capsys) -> None:
    """Resetting an absent database is a no-op that creates nothing."""
    db = tmp_path / "data" / "absent.db"
    assert main(["reset", "--db", str(db), "--raw-dir", str(tmp_path / "raw"), "--with-raw", "-y"]) == 0
    assert "nothing to delete" in capsys.readouterr().out
    assert not (tmp_path / "data").exists()


def test_reset_requires_yes_outside_a_terminal(tmp_path: Path, monkeypatch, capsys) -> None:
    """Without --yes and without a terminal to ask in, nothing is deleted."""
    db, raw = make_storage(tmp_path)
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    assert main(["reset", "--db", str(db), "--raw-dir", str(raw)]) == 2
    assert db.exists()
    assert "--yes" in capsys.readouterr().err


def test_reset_asks_for_confirmation_in_a_terminal(tmp_path: Path, monkeypatch) -> None:
    """In a terminal, anything but 'y' aborts; 'y' deletes."""
    db, raw = make_storage(tmp_path)
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda _prompt: "n")
    assert main(["reset", "--db", str(db), "--raw-dir", str(raw)]) == 1
    assert db.exists()
    monkeypatch.setattr("builtins.input", lambda _prompt: "y")
    assert main(["reset", "--db", str(db), "--raw-dir", str(raw)]) == 0
    assert not db.exists()


def test_reset_refused_while_an_ingest_holds_the_database(tmp_path: Path, capsys) -> None:
    """While the lock is held (ingest running), reset deletes nothing."""
    db, raw = make_storage(tmp_path)
    with exclusive(db):
        assert main(["reset", "--db", str(db), "--raw-dir", str(raw), "--with-raw", "-y"]) == 1
    assert db.exists() and raw.exists()
    assert "ingest is running" in capsys.readouterr().err


def test_second_ingest_on_the_same_database_is_refused(tmp_path: Path) -> None:
    """Only one ingest at a time per database (single-writer assumption, DECISIONS §8)."""
    settings = Settings(db_path=tmp_path / "t.db", raw_dir=tmp_path / "raw", log_dir=tmp_path / "logs",
                        results_dir=tmp_path / "results")
    config = Config(name="t", feeds=(Feed("f", "http://127.0.0.1:9/rss", "tech"),), settings=settings)
    with exclusive(settings.db_path):
        with pytest.raises(DatabaseBusy):
            asyncio.run(run_ingest(config, stages=["index"], write_files=False))
