"""Raw layer (bronze): fetched bodies stored gzip-compressed, keyed by article_id (DECISIONS §5).

Write = temp file + atomic rename, done *before* the DB commit. A crash in between leaves an orphan
file that the retry overwrites with the same content.
"""

from __future__ import annotations

import gzip
import os
import tempfile
from pathlib import Path


def raw_relpath(article_id: str) -> str:
    """Path of an article's raw file relative to `raw_dir`, sharded by the first two hex characters."""
    return f"{article_id[:2]}/{article_id}.html.gz"


def write_raw(raw_dir: Path, article_id: str, body: bytes) -> tuple[str, int]:
    """Atomically write `body` compressed. Returns (path relative to raw_dir, compressed size)."""
    rel = raw_relpath(article_id)
    target = raw_dir / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    data = gzip.compress(body, compresslevel=6, mtime=0)  # mtime=0: same input -> same bytes
    fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".tmp-", suffix=".gz")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, target)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return rel, len(data)


def read_raw(raw_dir: Path, rel: str) -> bytes:
    """Read and decompress a raw file written by `write_raw`."""
    return gzip.decompress((raw_dir / rel).read_bytes())
