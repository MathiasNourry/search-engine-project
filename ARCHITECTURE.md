# ARCHITECTURE

## 1. Proof of concept: design choices put to the test

The MVP rests on three design choices (DECISIONS §3–§8). Each one is checked here against a live run, with
the protocol to reproduce it and the run report it produced.

| Design choice | What must hold | Evidence | Verdict |
|---|---|---|---|
| **Idempotence** | Running the pipeline twice changes nothing | [1.1](#11-idempotence): cold run vs warm run | ✅ |
| **Fault tolerance** | A process killed mid-run loses nothing and duplicates nothing | [1.2](#12-fault-tolerance): SIGKILL during fetch and during extract, then resume | ✅ |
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

**Protocol.** Kill the process after 20 s or 38 s, check the state it left, then resume. Where the kill
lands depends on how many articles the feeds hold at that moment (the fetch stage lasts as long as the busiest
host's queue).

```bash
uv run newsearch reset --with-raw --yes

# Kill the Python process itself after N seconds (N = 20, then 38).
# Don't use `uv run … & kill -9 $!`: $! is the uv process. uv runs the program as a child process and
# can't pass SIGKILL on, so the ingest would keep running on its own.
.venv/bin/newsearch ingest --config bench/configs/feeds_5.toml & PID=$!; sleep 20; kill -9 $PID

# 1. Article states, and search index = indexed articles
sqlite3 -readonly data/newsearch.db "SELECT status, COUNT(*) FROM articles GROUP BY 1;"
sqlite3 -readonly data/newsearch.db "SELECT (SELECT COUNT(*) FROM articles_fts_docsize), (SELECT COUNT(*) FROM articles WHERE status = 'indexed');"

# 2. Raw layer: one file per article that recorded one, and every file readable
sqlite3 -readonly data/newsearch.db "SELECT COUNT(*) FROM articles WHERE raw_path IS NOT NULL;"
find data/raw -name '*.html.gz' | wc -l
find data/raw -name '*.html.gz' -exec gzip -t {} + && echo "raw files OK"

# 3. Resume
uv run newsearch ingest --config bench/configs/feeds_5.toml
uv run newsearch stats
```

`articles_fts_docsize` holds one row per document in the search index. Counting `articles_fts` itself would
read the `documents` table, which also holds articles extracted but not yet indexed.

**Result.** Three killed runs:

| Run | Kill after | Stage interrupted | `discovered` | `fetched` | `extracted` | `indexed` | Rows with a raw file = files on disk | Raw files readable (gzip) |
|---|---|---|---|---|---|---|---|---|
| A | 20 s | fetch | 62 | 89 | 0 | 0 | ✅ | ✅ all |
| B | 38 s | extract | 0 | 112 | 18 | 0 | ✅ | ✅ all |
| C | 38 s | fetch | ≈ 7 | ≈ 142 | 0 | 0 | — | — |

*Total articles differ between runs (151, 130, 149) because the feeds' contents changed between executions. In
B the feeds held 130 articles and fetching ended before 38 s. In C they held 149, and ESPN alone had 45 at
1 request/s, so its queue was still running at 38 s. Run C's state is inferred from its restart report below
(the restart extracted all 149 articles, so none had been extracted before the kill); its state wasn't queried
directly.*

**Resume of run C:** [`feeds_5__20261204T193417Z-d385`](bench/results/feeds_5__20261204T193417Z-d385.md)

| | Restart after the kill |
|---|---|
| Duration / status | 10.95 s, `completed` |
| Feed entries seen → new | 109 → **0** (all already known: nothing discovered twice) |
| Pages fetched | **7** (the ESPN queue left by the kill) · 1.07 MB, vs ≈ 53 MB for a full run |
| Extracted / indexed | 149 (148 ok, 1 thin page rejected) / 148 |
| Final totals: indexed / rejected / duplicate | **148 / 1 / 0** |
| Search index = indexed articles | 148 = 148 ✅ |

**Verdict ✅.**
- **Right after a kill (A, B):** the database is consistent. Every article sits in one valid state (the work queue of the stage that was running) and nothing is half written. Each article that recorded a raw file has it on disk, and every file is intact.
- **On resume (C):** the next run takes each queue up where it stopped. It fetches only the 7 pages left, re-fetches none of the 142 already downloaded, then extracts and indexes everything. It ends with no duplicate and a consistent index, in 11 s instead of ≈ 50 s for a full cold run.

Two traces of a kill, both harmless by design:
- **The killed run stays `running` in the `runs` table:** it never got to write its end.
- **A kill in the middle of writing a raw file leaves a `.tmp-*` file:** it's never read and isn't cleaned up. A kill between a file's write and its commit leaves a complete file that no row points to yet; the retry rewrites it.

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

## 2. Limits and next steps (outside the 4 h budget)

### 2.1 What the runs already show
- **Fetch is bounded by politeness, not by the machine.** With one request per second per host, the fetch stage
  lasts as long as the busiest host's queue, not the total number of articles. In the cold run of §1.1, ESPN
  (45 articles, the busiest host) sets fetch at 45.6 s; same in §1.3 (45 articles, 45.0 s).
- **Extraction is the first machine-bound stage to give way.** A synthetic benchmark (`bench --synthetic`,
  corpus copied ×1 to ×100) showed extraction slowing as the corpus grew, and exposed a full-table scan in the
  duplicate lookup, since fixed by an index on `articles.url`.

### 2.2 Tests not completed
- **Synthetic benchmark:** its numbers are not reported. Copy generation leaked canonical URLs (≈ 31 % of copies
  collapsed as duplicates), and identical vocabulary across copies makes search latency a worst case. Next: fix
  the copies, then re-run ×1–×100 with extraction and ×1000 index-only, with the `articles.url` index.
- **Steady state:** hourly runs over 24 h, to measure the real articles/day of the feeds and the freshness lag
  outside a cold start.
- **Feeds axis:** a `feeds_50` config, to confirm the politeness model with more hosts.
- **Relevance:** the hand-judged query set planned as a success criterion (DECISIONS §0) was not built. Manual
  searches returned results of uneven relevance; search quality was deliberately left aside in favour of the
  pipeline.

### 2.3 Directions to scale
- **More hosts, not faster hosts.** A single host's queue drains at 1 request/s whatever the infrastructure.
  Distributed fetch workers, each owning a set of hosts (so politeness stays local to one worker), raise the
  number of hosts handled in parallel. They don't speed up one big publisher. In steady state each poll only
  brings the articles published since the last one, so politeness mostly weighs on cold starts and backfills.
- **A continuous pipeline.** Stages currently wait for each other: extraction starts once the slowest host's
  queue is done. Running them as concurrent workers lets a fast host's articles be extracted and searchable
  within seconds instead of waiting for the slowest queue (≈ 45 s on feeds_5). The gain is freshness more than
  throughput (extract + index are ≈ 5 % of a cold run). The articles table is already the work queue (each
  stage claims by status) but SQLite single-writer is the bottleneck; in WAL mode SQLite allows only one write at 
  a time (even if at our scale the lock won't be saturated it'll be a limit at scale). Many track to move on at scale: 
  - row-level locks to manage many workers write concurrently;
  - split state and indexing database to avoid conflict AND allow to have a dedicated db technology based on the need 
  (state = OLTP transaction -> Postgres | search = dedicated fuzzy matching, ranking... algo -> Elasticsearch)