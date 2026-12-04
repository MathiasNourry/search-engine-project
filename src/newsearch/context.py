"""Per-run context shared by all stages."""

from __future__ import annotations

import os
import random
import signal
from collections import Counter
from dataclasses import dataclass, field

from newsearch.config import Settings
from newsearch.monitoring.logs import get_logger
from newsearch.storage.store import Store

log = get_logger("context")


def _crash_after_from_env() -> int | None:
    """Read the crash-injection threshold from `NEWSEARCH_CRASH_AFTER` (None when unset)."""
    value = os.environ.get("NEWSEARCH_CRASH_AFTER")
    return int(value) if value else None


@dataclass
class RunContext:
    """State shared by the stages of one run: store, settings, run id, RNG, stop flag, counters."""
    store: Store
    settings: Settings
    run_id: str
    rng: random.Random = field(default_factory=random.Random)
    stopping: bool = False
    # Run-level counters that are not derivable from the DB afterwards (dedup level, discover stats).
    counters: Counter[str] = field(default_factory=Counter)
    # Fault injection for the crash test (DECISIONS §14): the process kills itself with SIGKILL
    # right after its N-th committed transaction.
    crash_after: int | None = field(default_factory=_crash_after_from_env)
    commits: int = 0

    def after_commit(self) -> None:
        """Count a committed transaction; kill the process once the crash-injection threshold is reached."""
        self.commits += 1
        if self.crash_after is not None and self.commits >= self.crash_after:
            log.warning("crash.injected", extra={"commits": self.commits})
            sigkill = getattr(signal, "SIGKILL", None)
            if sigkill is not None:
                os.kill(os.getpid(), sigkill)
            os._exit(137)
