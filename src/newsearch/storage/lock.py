"""Advisory lock on a database: one `ingest` at a time, and `reset` refuses while an ingest holds it.

The lock is an OS file lock on `<db>.lock` (flock on Linux/macOS, msvcrt on Windows). The operating
system releases it when the process exits, even on SIGKILL, so a crashed run never leaves it stale.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO


class DatabaseBusy(RuntimeError):
    """Another process holds the lock of this database (an ingest is running)."""


def lock_path(db_path: str | Path) -> Path:
    """Path of the lock file that guards `db_path`."""
    return Path(f"{db_path}.lock")


def _acquire(fh: IO[str]) -> None:
    """Take the OS lock without waiting; raise DatabaseBusy if it is held elsewhere."""
    try:
        if sys.platform == "win32":
            import msvcrt

            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:  # BlockingIOError / PermissionError
        raise DatabaseBusy(str(exc)) from None


def _release(fh: IO[str]) -> None:
    """Release the OS lock (closing the file would release it too)."""
    if sys.platform == "win32":
        import msvcrt

        fh.seek(0)
        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


@contextmanager
def exclusive(db_path: str | Path) -> Iterator[None]:
    """Hold the database lock for the duration of the block; raise DatabaseBusy if already held."""
    path = lock_path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(path, "a+", encoding="utf-8")  # noqa: SIM115 - kept open for the duration of the lock
    try:
        _acquire(fh)
        try:
            fh.seek(0)
            fh.truncate()
            fh.write(f"{os.getpid()}\n")  # informative only
            fh.flush()
            yield
        finally:
            _release(fh)
    finally:
        fh.close()
