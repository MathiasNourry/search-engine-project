# ARCHITECTURE

## 1. Proof of concept: design choices put to the test

The MVP rests on three design choices (DECISIONS §3–§8). Each one is checked here against a live run, with
the protocol to reproduce it and the run report it produced.

| Design choice | What must hold | Evidence | Verdict |
|---|---|---|---|
| **Idempotence** | Running the pipeline twice changes nothing | [1.1](#11-idempotence): cold run vs warm run | ✅ |
| **Fault tolerance** | A process killed mid-run loses nothing and duplicates nothing | [1.2](#12-fault-tolerance): SIGKILL then resume | ⏳ to re-run |
| **Error management** | A failing host does not block the others | [1.3](#13-error-management): config with an invalid host | ✅ |

All runs: Linux 6.8 x86_64, Python 3.13.18, SQLite 3.54.1, default settings (1 s between requests to the same
host, 5 attempts, 4 extraction workers), config `feeds_5` (one feed per category, five publishers), on
2026-12-04 between 18:37 and 18:59 UTC.

---

### 1.1 Idempotence

**How it is built.**
- **Identity from the URL:** `article_id = sha256(normalized URL)`. A known article is inserted with `ON CONFLICT DO NOTHING`.
- **Guarded state changes:** every transition only applies to a row still in the expected state (`WHERE id = ? AND status = <expected>`), so a replayed step is a no-op.
- **No re-fetch:** an indexed article is never fetched again (first version kept).
- **Conditional GET on feeds:** an unchanged feed answers `304` with no body.

**Protocol.**

```bash
uv run newsearch reset --with-raw --yes
uv run newsearch ingest --config bench/configs/feeds_5.toml     # cold: empty database
uv run newsearch ingest --config bench/configs/feeds_5.toml     # warm: same config, 12 s later
```

**Result.** Cold [`feeds_5__20261204T183741Z-7cf7`](bench/results/feeds_5__20261204T183741Z-7cf7.md) ·
warm [`feeds_5__20261204T183842Z-7f37`](bench/results/feeds_5__20261204T183842Z-7f37.md)

| | Cold run | Warm run |
|---|---|---|
| Wall time | 49.5 s | **1.2 s** |
| Feeds: full answer / `304 Not Modified` | 5 / 0 | 3 / 2 |
| Feed entries seen → new articles | 150 → 150 | 110 → **0** (all already known) |
| Pages fetched / extracted / indexed | 150 / 150 / 149 | **0 / 0 / 0** |
| Bytes downloaded | 53.3 MB | **0.07 MB** |
| Articles after the run: indexed / rejected / duplicate | 149 / 1 / 0 | **149 / 1 / 0** |
| Search index = indexed articles | 149 = 149 ✅ | 149 = 149 ✅ |

**Verdict ✅.** The second run makes no article request and leaves every count unchanged. Its only cost
(1.2 s, 74 KB) is reading the feeds:
- **Two feeds answered `304`.**
- **Three sent their full content again:** all 110 entries were recognized as known.

The one rejected article is a page with almost no extractable text (`thin_content`), and the warm run doesn't
retry it either: a permanent error stays terminal.

---

### 1.2 Fault tolerance

**How it is built.**
- **No half-done steps:** every state change is one SQLite transaction (WAL), and no "in progress" state is ever stored. A step that didn't commit simply never happened and is redone by the next run.
- **Atomic indexing:** the move to `indexed` and the insert into the full-text index are the same transaction, so state and index can't diverge.
- **Raw files before commits:** fetched pages are written to the raw layer (temp file + atomic rename) *before* the transaction that records them. A kill in between leaves an orphan file that the retry overwrites.
- **No stuck lock:** the ingest lock is an OS file lock, released by the kernel when the process dies, so a killed run never blocks the next one.

**Protocol.**

```bash
uv run newsearch reset --with-raw --yes

# Start the ingest and kill the Python process itself after 20 s.
# Don't use `uv run … & kill -9 $!`: $! is the uv process. uv runs the program as a child process and
# can't pass SIGKILL on, so the ingest would keep running on its own.
.venv/bin/newsearch ingest --config bench/configs/feeds_5.toml & PID=$!; sleep 20; kill -9 $PID

# State left by the killed run
sqlite3 -readonly data/newsearch.db "SELECT status, COUNT(*) FROM articles GROUP BY 1;"
sqlite3 -readonly data/newsearch.db "SELECT (SELECT COUNT(*) FROM articles_fts_docsize), (SELECT COUNT(*) FROM articles WHERE status = 'indexed');"
sqlite3 -readonly data/newsearch.db "SELECT run_id, status FROM runs ORDER BY started_at;"

uv run newsearch ingest --config bench/configs/feeds_5.toml    # resume
uv run newsearch stats
```

`articles_fts_docsize` holds one row per document in the search index. Counting `articles_fts` itself would
read the `documents` table, which also holds articles extracted but not yet indexed.

**What must hold.**
1. **After the kill:** every article is in a single, valid state, and the search index holds exactly the indexed articles (the two numbers are equal). The killed run stays recorded as `running`, since it never got to write its end.
2. **Resume run:** the articles discovered before the kill come back as *already known*. Only the work left is done: no page already fetched is fetched again.
3. **At the end:** totals match a run without a kill, `stats` reports `index_consistent: true`, and there are no duplicates.

**Result.** ⏳ *To re-run with the protocol above.* The report previously recorded for this test
([`feeds_5__20261204T185804Z-7e46`](bench/results/feeds_5__20261204T185804Z-7e46.md)) shows an uninterrupted run:
- **No kill:** it lasted 39.5 s and ended `completed`, whereas the kill was due after 20 s.
- **Nothing resumed:** all 130 articles were new, none already known.

The `kill -9` had stopped `uv` only, not the ingest. The automated version of this test (process killed
right after its N-th commit, `NEWSEARCH_CRASH_AFTER=N`) is part of the test suite.

---

### 1.3 Error management

**How it is built.**
- **One lane per host:** each host has its own request queue, so a slow or failing host only delays itself.
- **Every failure is classified:** transient errors (timeout, connection, `5xx`, unreachable robots.txt) are retried with backoff; permanent ones (`404`, robots.txt disallow, page without text) end at once.
- **Feeds:** a failed feed is recorded (status, consecutive failures) and tried again at the next run.
- **Circuit breaker:** a host failing 5 times in a row is paused for the rest of the run.

**Protocol.** Config [`feeds_5_invalid_host.toml`](bench/configs/feeds_5_invalid_host.toml) = `feeds_5` plus a
sixth feed on a host that doesn't exist (`https://feed.invalid/rss`; `.invalid` is reserved and never
resolves).

```bash
uv run newsearch reset --with-raw --yes
uv run newsearch ingest --config bench/configs/feeds_5_invalid_host.toml
uv run newsearch stats         # the invalid feed is listed under "unhealthy_feeds"
```

**Result.** [`feeds_5_invalid_host__20261204T184021Z-5bab`](bench/results/feeds_5_invalid_host__20261204T184021Z-5bab.md),
compared with the cold run of 1.1:

| | `feeds_5` (1.1, cold) | `feeds_5_invalid_host` |
|---|---|---|
| Run status | completed | **completed** |
| Feeds ok / failed | 5 / 0 | 5 / **1** (`robots_unavailable`) |
| New articles → indexed / rejected | 150 → 149 / 1 | 151 → 150 / 1 |
| Fetch: pages / errors | 150 / 0 | 151 / **0** |
| Wall time | 49.5 s | 48.8 s |
| Hosts paused | none | none |
| Search index = indexed articles | 149 = 149 ✅ | 150 = 150 ✅ |

**Verdict ✅.** The invalid feed fails and is recorded as failed. The five valid feeds are processed in full,
in the same time as without it, and the run still completes with a consistent index. The failure is data
in the report, not a crash.

Two details:
- **Why `robots_unavailable`:** that's the error class because the first request to a new host is for its robots.txt, and it's that request which fails (the name doesn't resolve). The underlying network error is kept in the feed's `last_error`.
- **Why no pause:** one failure stays below the circuit-breaker threshold (5 in a row), so the host isn't paused.
