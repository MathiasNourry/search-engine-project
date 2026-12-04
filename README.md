# newsearch — a news search engine, built as a data pipeline

`newsearch` ingests English news from RSS feeds and lets you search them from the command line.
It is a prototype with a **data engineering** focus: the pipeline is reliable (retries, dead letters, no
lost or duplicated articles), **observable** (JSON logs, a metrics report per run) and **re-runnable**
(every stage is idempotent and can be replayed). Ranking is deliberately simple: BM25 with a recency decay.

Everything runs on one laptop: Python + one SQLite file. Nothing to install or run as a server.

- Design decisions and their rationale: [DECISIONS.md](DECISIONS.md)
- Design choices put to the test (idempotence, fault tolerance, error management): [ARCHITECTURE.md](ARCHITECTURE.md)
- Tutorial from a fresh laptop: [§3](#3-tutorial-from-zero-to-hero)
- Every CLI option: [§4](#4-cli-reference) · every config setting: [§5](#5-configuration-reference)

---

## Contents

1. [How it works](#1-how-it-works)
2. [Quick start](#2-quick-start)
3. [Tutorial: from zero to hero](#3-tutorial-from-zero-to-hero)
4. [CLI reference](#4-cli-reference)
5. [Configuration reference](#5-configuration-reference)
6. [What is on disk](#6-what-is-on-disk)
7. [Tests](#7-tests)
8. [Troubleshooting](#8-troubleshooting)
9. [Repository layout](#9-repository-layout)

---

## 1. How it works

```
 bench/configs/*.toml           data/raw/                 SQLite: data/newsearch.db
 ┌──────────────┐   discover   ┌──────────┐   extract   ┌──────────────────────────────┐
 │  RSS feeds   │ ───────────► │ raw HTML │ ──────────► │ documents (title, body)      │
 └──────────────┘   + fetch    │  .html.gz│ trafilatura │   └─ index ─► articles_fts   │◄── newsearch search
                    (polite    └──────────┘  (process   │ articles  = state + queue    │
                     async)                   pool)     │ attempts  = event log        │
                                                        │ runs      = run reports      │
                                                        └──────────────────────────────┘
```

One `ingest` run executes four stages in order. Each stage reads the articles waiting in its input state,
processes them and commits the new state; the `articles` table *is* the work queue.

| Stage | Moves articles | What happens |
|---|---|---|
| `discover` | feeds → `discovered` | Each feed is fetched with a conditional GET (an unchanged feed answers `304`), parsed, and its links are normalized (`https`, no tracking parameters, no fragment…) and inserted once: `article_id = sha256(normalized URL)`. |
| `fetch` | `discovered` → `fetched` | The article page is downloaded politely (robots.txt, ≥ 1 s between requests to the same host, hosts in parallel) and stored compressed in the **raw layer** `data/raw/`. |
| `extract` | `fetched` → `extracted` / `duplicate` | trafilatura extracts the main text from the raw HTML. Exact duplicates (same canonical URL, or same normalized text) are flagged `duplicate`. |
| `index` | `extracted` → `indexed` | The text enters the SQLite FTS5 index, **in the same transaction** as the state change. |

Failures never block the run:

- **Transient** errors (timeout, connection error, `5xx`, `429`) are retried later with exponential backoff
  (the retry time is stored in the database, so it survives restarts). After 5 failed attempts → `dead`.
- **Permanent** errors (`404`, robots.txt disallow, not HTML, page too big, page with almost no text) end
  immediately as `rejected` — unless the RSS summary is long enough, in which case it is indexed instead.
- A host failing 5 times in a row is **paused** for the rest of the run (circuit breaker).

```
discovered ──► fetched ──► extracted ──► indexed            success
     │            └──► duplicate                             same canonical URL or same text
     ├──► extracted (text from the RSS summary)              permanent error + usable summary
     ├──► rejected                                           permanent error, no usable summary
     └──► dead                                               transient errors, attempts exhausted
```

**Search** quotes every word of the query (so any input is safe), asks FTS5 for the **top 500 matches by BM25**
(title weighted ×5), then re-ranks those candidates by multiplying each score by a recency factor:
`score = bm25 × (0.5 + 0.5 × 2^(−age_hours / 48))`. A fresh article wins between two equal matches; the
0.5 floor keeps a strong old match above a weak fresh one.

Every run writes a **metrics report** (throughput per stage, failure and duplicate rates, freshness lag,
per-host latency…) to `bench/results/` and logs every event as **JSON lines** to `data/logs/`.

---

## 2. Quick start

Already have `git` and [uv](https://docs.astral.sh/uv/)? From a terminal:

```bash
git clone https://github.com/MathiasNourry/search-engine-project.git
cd search-engine-project
uv sync                                                        # Python 3.13 + dependencies, from uv.lock
uv run newsearch ingest --config bench/configs/feeds_5.toml    # ~1-2 min: 5 feeds
uv run newsearch search "interest rates"
```

Otherwise, follow the tutorial below.

---

## 3. Tutorial: from zero to hero

This tutorial assumes a laptop with nothing installed but an internet connection. Allow 15 minutes.
Commands are for **macOS / Linux** (any terminal) and **Windows** (PowerShell) where they differ.
Run every command from the repository folder unless told otherwise.

### Step 1 — Open a terminal

- **macOS**: `⌘ Space`, type *Terminal*, Enter.
- **Linux**: `Ctrl Alt T` on most distributions.
- **Windows**: Start menu → *Windows PowerShell*. (Everything works in PowerShell. WSL also works and
  behaves like Linux.)

### Step 2 — Install git

Check first: `git --version`. If it prints a version, skip to step 3.

| OS | Command |
|---|---|
| macOS | `xcode-select --install` (then click *Install* in the dialog) |
| Ubuntu / Debian | `sudo apt update && sudo apt install -y git` |
| Fedora | `sudo dnf install -y git` |
| Windows | `winget install --id Git.Git -e`, then **close and reopen** PowerShell |

### Step 3 — Install uv

[uv](https://docs.astral.sh/uv/) is the only tool you need: it installs the right Python version, creates the
virtual environment and installs the exact dependency versions from `uv.lock`. You do **not** need to install
Python yourself.

```bash
# macOS / Linux
curl -LsSf https://astral.sh/uv/install.sh | sh
```
```powershell
# Windows (PowerShell)
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

Then **close and reopen the terminal** (so it finds `uv`) and check:

```bash
uv --version          # e.g. uv 0.x.y
```

(Homebrew users can also run `brew install uv`.)

### Step 4 — Get the code

```bash
git clone https://github.com/MathiasNourry/search-engine-project.git
cd search-engine-project
```

### Step 5 — Create the environment

```bash
uv sync
```

What happens: uv reads `.python-version` (3.13), downloads that Python if needed, creates `.venv/` in the
folder and installs the locked dependencies (`httpx`, `feedparser`, `trafilatura`, `protego`, and `pytest`
for development). Nothing is installed globally. Check:

```bash
uv run python --version     # Python 3.13.x
uv run newsearch --help     # lists the commands: ingest, search, stats, requeue
```

> Every command in this project goes through `uv run …`: it always uses the project's environment, so
> there is nothing to "activate".

### Step 6 — Run the tests (optional, 30 s, offline)

```bash
uv run pytest -q
```

All tests run against local fake websites started by the tests themselves: no internet needed. You should
see only passes (`… passed`).

### Step 7 — Check that the feeds respond

Feeds move from time to time. Before a first run, check that the URLs in the config answer `200`:

```bash
# macOS / Linux
grep '^url' bench/configs/feeds_5.toml | cut -d'"' -f2 | while read -r u; do
  printf '%s  %s\n' "$(curl -s -o /dev/null -w '%{http_code}' -A 'newsearch-bot/0.1' "$u")" "$u"
done
```
```powershell
# Windows (PowerShell)
Select-String '^url' bench/configs/feeds_5.toml | ForEach-Object {
  $u = ($_.Line -split '"')[1]
  try { $c = (Invoke-WebRequest $u -UseBasicParsing -UserAgent 'newsearch-bot/0.1').StatusCode } catch { $c = 'ERR' }
  "$c  $u"
}
```

A feed that does not answer `200` is not a problem for the pipeline (it is logged and counted as failed),
but you can replace its URL in the TOML file (see [§5](#5-configuration-reference)).

### Step 8 — First ingestion

Start small, with one feed per category:

```bash
uv run newsearch ingest --config bench/configs/feeds_5.toml
```

What you will see:

- **stderr** scrolls JSON log lines, one per event (`discover.ok`, `fetch.ok`, `extract.extracted`…).
  Add `--log-level WARNING` to see only problems.
- When the run ends, **stdout** prints a short summary:

```json
{
  "run_id": "20261204T091500Z-3f2a",
  "status": "completed",
  "duration_s": 74.2,
  "totals": {
    "by_status": {"discovered": 0, "fetched": 0, "extracted": 0, "indexed": 112,
                  "duplicate": 1, "rejected": 6, "dead": 0},
    "fts_documents": 112,
    "index_consistent": true
  },
  "report_files": ["bench/results/feeds_5__20261204T091500Z-3f2a.json",
                   "bench/results/feeds_5__20261204T091500Z-3f2a.md"]
}
```
*(Illustrative numbers — yours depend on what the feeds publish today.)*

The run takes about a minute or two: requests to one host are spaced by at least 1 second, and the five hosts
are fetched in parallel. `index_consistent: true` means the search index holds exactly the articles marked
`indexed`.

### Step 9 — Search

```bash
uv run newsearch search "interest rates"
uv run newsearch search "election" -k 5                # only 5 results
uv run newsearch search "climate" --sort recency       # newest first
uv run newsearch search "AT&T merger" --json           # JSON with the score breakdown
```

Text output, one block per result:

```
 1. <article title>
    <feed name> · 2026-12-04 08:12 UTC · score 9.87
    <link to the article>
```

Any input is accepted (`C++`, quotes, symbols…). All words must match; if no article contains all of them,
articles containing any of them are returned.

### Step 10 — Look at what happened

```bash
uv run newsearch stats
```

prints a health snapshot: articles per state, whether the index is consistent, feeds currently failing, and
the last run. Then open the run report written in `bench/results/` (the `.md` file reads well in any editor
or on GitHub): per-stage throughput and latency, error classes, duplicate rates, freshness lag, per-host
latency.

The full event log of the run is in `data/logs/<run_id>.jsonl`. If you have [jq](https://jqlang.org/):

```bash
jq -c 'select(.level != "INFO")' data/logs/*.jsonl          # warnings and errors only
jq -r '.event' data/logs/*.jsonl | sort | uniq -c           # how many events of each kind
```

### Step 11 — Run it again: nothing changes

```bash
uv run newsearch ingest --config bench/configs/feeds_5.toml --log-level WARNING
```

Already known articles are not fetched again and feeds that have not changed answer `304`. In the new
report, `fetch` and `extract` show **0 attempts** for old articles, and only articles published since the
first run are added. Running the pipeline twice never creates duplicates.

### Step 12 — Interrupt and resume

Start a bigger run and press **Ctrl-C** in the middle:

```bash
uv run newsearch ingest --config bench/configs/feeds_20.toml
# … Ctrl-C after a few seconds
```

The run stops taking new work, lets the requests in progress finish, writes its report with status
`interrupted` and exits (code 1). Nothing is lost: run the same command again and it picks up exactly where it
stopped. (A second Ctrl-C kills it immediately. Even then, every state change is a database transaction:
an interrupted step simply did not happen and is redone by the next run.)

> To simulate a crash rather than a clean stop, kill the Python process itself:
> `.venv/bin/newsearch ingest … & PID=$!; sleep 20; kill -9 $PID`. With `uv run … & kill -9 $!`, `$!` is the
> `uv` process: uv runs the program as a child process and can't pass SIGKILL on, so the ingest keeps running
> (see ARCHITECTURE §1.2).

> On Windows, Ctrl-C always stops the run immediately (Python cannot install the graceful handler there).
> Data stays consistent for the same reason; the run is recorded as `failed`.

### Step 13 — Replay a stage

Every stage can be run alone with `--stage` (repeatable). Since fetched pages are kept in `data/raw/`,
extraction and indexing never need the network:

```bash
uv run newsearch ingest --stage discover --stage fetch       # download only
uv run newsearch ingest --stage extract --stage index        # process what was downloaded, offline
```

Stages always run in pipeline order, whatever the order of the flags. A replay only processes articles
waiting in that stage's input state: already indexed articles are never processed again (the first version
of an article is kept, see DECISIONS §4).

### Step 14 — Deal with failures

```bash
uv run newsearch stats                        # "unhealthy_feeds" lists feeds failing right now
uv run newsearch requeue --status dead        # dead articles go back to the stage where they died
uv run newsearch requeue --status rejected    # rejected articles go back to "discovered"
uv run newsearch ingest                       # ...and the next run tries them again
```

Why an article failed is stored in the database (`last_error`, `reject_reason`) and in the logs
(`fetch.dead`, `fetch.rejected`, `extract.rejected` events with an `error_class`).

### Step 15 — Your own feed list

Copy a config and edit it:

```bash
cp bench/configs/feeds_5.toml bench/configs/my_feeds.toml
```

```toml
name = "my_feeds"

[settings]                       # optional: any setting of §5
db_path = "data/my_feeds.db"     # keep this experiment in its own database
min_host_delay_s = 2.0           # be even gentler

[[feeds]]
name = "NPR - Science"
url = "https://feeds.npr.org/1007/rss.xml"   # example: check it answers 200 (step 7)
category = "health"              # one of: politics, business, tech, health, sport
```

```bash
uv run newsearch ingest --config bench/configs/my_feeds.toml
uv run newsearch search "vaccine" --config bench/configs/my_feeds.toml   # uses data/my_feeds.db
```

### Step 16 — Look inside the database (optional)

The whole state is one SQLite file, `data/newsearch.db` (or the `db_path` of your config). There are three
ways to look inside it.

**A. Interactive session with the shell built into Python (nothing to install).**
Python 3.12+ ships a small SQLite shell, available in the project environment:

```bash
uv run python -m sqlite3 data/newsearch.db
```
```
sqlite3 shell, running on SQLite version 3.x
Connected to 'data/newsearch.db'
sqlite> SELECT status, COUNT(*) FROM articles GROUP BY status;
('indexed', 112)
('rejected', 6)
('duplicate', 1)
sqlite> .quit
```

It runs SQL and knows only `.help` and `.quit` (Ctrl-D also quits). There's no `.tables` or `.schema`: use
the `sqlite_schema` queries below. Each query can also run in one shot:
`uv run python -m sqlite3 data/newsearch.db "SELECT COUNT(*) FROM articles"`.
⚠️ If the path is wrong, this shell silently **creates** an empty database: check the
`Connected to '…'` line.

**B. Interactive session with the official `sqlite3` client (nicer display, read-only mode).**
Install it once:

| OS | Command |
|---|---|
| macOS | already installed (`sqlite3 --version`) |
| Ubuntu / Debian | `sudo apt install -y sqlite3` |
| Fedora | `sudo dnf install -y sqlite` |
| Windows | `winget install SQLite.SQLite` (or the "command-line tools" zip from sqlite.org/download.html), then reopen PowerShell |

```bash
sqlite3 -readonly data/newsearch.db
```
```
sqlite> .headers on
sqlite> .mode box                  -- aligned table output (or: .mode column)
sqlite> .tables                    -- list the tables
sqlite> .schema articles           -- columns of a table
sqlite> SELECT status, COUNT(*) AS n FROM articles GROUP BY status;
sqlite> .quit
```

`-readonly` guarantees you can't change anything by mistake. Put `.headers on` and `.mode box` in a
`~/.sqliterc` file to make them the default.

**C. From a Python one-liner** (scripts, notebooks):

```bash
uv run python -c "
import sqlite3
c = sqlite3.connect('file:data/newsearch.db?mode=ro', uri=True)   # read-only
for row in c.execute('SELECT status, COUNT(*) FROM articles GROUP BY status'): print(row)
"
```

**Useful queries** (they work in all three):

```sql
-- what is in the database (tables and views)
SELECT name, type FROM sqlite_schema
WHERE name NOT LIKE 'sqlite_%' AND name NOT LIKE 'articles_fts_%' ORDER BY type, name;
SELECT sql FROM sqlite_schema WHERE name = 'articles';          -- the schema of one table

-- articles per state
SELECT status, COUNT(*) AS n FROM articles GROUP BY status ORDER BY n DESC;

-- the latest indexed articles
SELECT published_at, category, title FROM articles
WHERE status = 'indexed' ORDER BY published_at DESC LIMIT 10;

-- why articles failed
SELECT status, COALESCE(reject_reason, last_error) AS why, COUNT(*) AS n
FROM articles WHERE status IN ('rejected', 'dead') GROUP BY 1, 2 ORDER BY n DESC;

-- errors per host (attempts_v adds the host to every attempt)
SELECT host, error_class, COUNT(*) AS n FROM attempts_v
WHERE error_class IS NOT NULL GROUP BY 1, 2 ORDER BY n DESC LIMIT 10;

-- feed health
SELECT name, last_status, consecutive_failures, last_fetched_at FROM feeds
ORDER BY consecutive_failures DESC;

-- the last runs, with two metrics read from their JSON report
SELECT run_id, config_name, status,
       json_extract(summary_json, '$.duration_s') AS duration_s,
       json_extract(summary_json, '$.freshness.freshness_lag_h_p50') AS freshness_lag_p50_h
FROM runs ORDER BY started_at DESC LIMIT 5;

-- raw full-text search (BM25 only, without the recency factor or the query sanitization of `newsearch search`)
SELECT a.title, round(-bm25(articles_fts, 5.0, 1.0), 2) AS relevance
FROM articles_fts JOIN articles a ON a.id = articles_fts.rowid
WHERE articles_fts MATCH 'inflation' ORDER BY bm25(articles_fts, 5.0, 1.0) LIMIT 10;

-- index consistency: both numbers must be equal
SELECT (SELECT COUNT(*) FROM articles_fts_docsize) AS fts_documents,
       (SELECT COUNT(*) FROM articles WHERE status = 'indexed') AS indexed;
```

Main tables: `articles` (one row per article: state, dates, errors), `feeds` (feed health), `attempts` /
`attempts_v` (one row per attempt, with its host), `runs` (one row per run, with the JSON summary),
`documents` and `articles_fts` (the text and its index). Details in [§6](#6-what-is-on-disk).

> **Read, don't write.** Opening a session while an `ingest` is running is fine (WAL mode). But changing
> rows by hand bypasses the pipeline's guarded transitions and can desynchronize the state and the index.
> Use `newsearch requeue` to retry failures, or delete `data/` to start over. A write transaction left
> open in a shell also blocks the running ingest until you commit or quit.

### Step 17 — Benchmark a bigger volume (offline)

Once you have a corpus (step 8 or 12), simulate 10× and 100× more articles to see how extraction, indexing and
search scale on your machine:

```bash
uv run newsearch bench --synthetic x1 x10 x100
uv run newsearch bench --synthetic x1000 --skip-extract     # index + search only, much faster
```

Each factor builds its own temporary database under `data/bench/synthetic/`, so your real database is not
touched. The comparison table is written to `bench/results/synthetic__<timestamp>.md`. See
[`bench --synthetic`](#bench---synthetic--scale-benchmark-offline-b2) for what is measured.

### Step 18 — Start over

```bash
uv run newsearch reset --with-raw        # asks for confirmation; add -y in scripts
```

This deletes the database (with its `-wal`, `-shm` and `.lock` files) and the raw layer. Logs and run reports
are kept. `reset` refuses to run while an `ingest` is running on that database. To wipe absolutely everything
the pipeline created, delete the `data/` folder (`rm -rf data/`, or `Remove-Item -Recurse data` on Windows).

---

## 4. CLI reference

```
uv run newsearch <command> [options]
uv run newsearch --help                 # list of commands
uv run newsearch <command> --help       # options of a command
```

Commands: `ingest`, `search`, `stats`, `requeue`, `reset`, `bench`.

Run commands from the repository root: relative paths (configs, `data/`, `bench/results/`) are resolved from
the current directory.

### `ingest` — run the pipeline once

```
uv run newsearch ingest [--config TOML] [--stage STAGE ...] [--db FILE] [--raw-dir DIR]
                        [--max-wait SECONDS] [--log-level LEVEL]
```

| Option | Default | Description |
|---|---|---|
| `--config TOML` | `bench/configs/feeds_20.toml` | Feed list and settings overrides ([§5](#5-configuration-reference)). |
| `--stage STAGE` | all four | Run only this stage: `discover`, `fetch`, `extract` or `index`. Repeatable. Stages always run in pipeline order. |
| `--db FILE` | `settings.db_path` (`data/newsearch.db`) | SQLite database to use. Created if missing. |
| `--raw-dir DIR` | `settings.raw_dir` (`data/raw`) | Where raw pages are written (fetch) and read (extract). |
| `--max-wait SECONDS` | `settings.max_wait_s` (`60`) | How long each stage may sit idle waiting for retries that are scheduled soon. Retries due later are left for the next run. `0` = never wait. |
| `--log-level LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` or `ERROR`. Applies to stderr and to the log file. |

Output:
- **stdout**: JSON summary (`run_id`, `status`, `duration_s`, `totals`, `report_files`).
- **stderr** and `data/logs/<run_id>.jsonl`: JSON log lines.
- `bench/results/<config>__<run_id>.json` and `.md`: the full run report.

Exit code: `0` if the run completed, `1` if it was interrupted or failed.

### `search` — query the index

```
uv run newsearch search QUERY [-k N] [--sort relevance|recency] [--json] [--db FILE] [--config TOML]
```

| Option | Default | Description |
|---|---|---|
| `QUERY` | — | Free text. Quote it if it contains spaces. Every word must match; falls back to "any word" when nothing matches all. |
| `-k N` | `10` | Number of results. |
| `--sort` | `relevance` | `relevance` = BM25 × recency decay; `recency` = newest first. Both apply to the top 500 BM25 candidates (see DECISIONS §9). |
| `--json` | off | JSON array with `title`, `link`, `source`, `category`, `published_at`, `score`, `relevance`, `recency`. |
| `--db FILE` | `data/newsearch.db` | Database to search. |
| `--config TOML` | — | Read the database path and the ranking settings (`title_weight`, `recency_floor`, `half_life_hours`…) from this config. `--db` wins over it. |

Only titles, links and metadata are served; full texts are stored for indexing only.
Exit code: `0`, or `2` if the database does not exist.

### `stats` — health snapshot

```
uv run newsearch stats [--db FILE] [--config TOML]
```

Prints JSON: `articles_by_status`, `fts_documents`, `index_consistent` (FTS documents = indexed articles),
`unhealthy_feeds` (feeds whose last fetches failed), `last_run`. Exit code `2` if the database does not exist.

### `requeue` — retry terminal failures

```
uv run newsearch requeue --status dead|rejected [--db FILE] [--config TOML]
```

| `--status` | Effect |
|---|---|
| `dead` | Articles that exhausted their retries go back to the stage where they failed, with a fresh retry budget. |
| `rejected` | Articles rejected for a permanent reason go back to `discovered` (useful after changing a setting such as `min_text_chars`, or once a site fixed its robots.txt). |

The next `ingest` processes them. Exit code `2` if the database does not exist.

### `reset` — delete the storage

```
uv run newsearch reset [--with-raw] [-y] [--db FILE] [--raw-dir DIR] [--config TOML]
```

| Option | Default | Description |
|---|---|---|
| `--with-raw` | off | Also delete the raw layer (`settings.raw_dir`). Without it the raw files stay on disk, but nothing references them any more: the next `ingest` downloads pages again. |
| `-y`, `--yes` | off | Don't ask for confirmation. Required when not running in a terminal (scripts, CI). |
| `--db FILE` | `data/newsearch.db` | Database to delete, with its `-wal`, `-shm` and `.lock` companions. |
| `--raw-dir DIR` | `data/raw` | Raw layer deleted by `--with-raw`. |
| `--config TOML` | — | Read `db_path` / `raw_dir` from this config. |

Logs (`data/logs/`) and run reports (`bench/results/`) are never deleted. Exit codes: `0` deleted (or nothing to
delete), `1` aborted or an ingest is running, `2` `--yes` missing outside a terminal.

**Safety:** an `ingest` holds a lock on its database (`<db>.lock`, an OS file lock released automatically when
the process exits, even if it is killed). `reset` refuses while that lock is held, and so does a second
`ingest` on the same database.

### `bench --synthetic` — scale benchmark, offline (B2)

```
uv run newsearch bench --synthetic xN [xN ...] [--skip-extract] [--seed-db FILE] [--seed-raw-dir DIR]
                       [--max-seed N] [--work-dir DIR] [--keep] [--repeat N] [--results-dir DIR]
                       [--config TOML] [--log-level LEVEL]
```

Simulates a feed volume N times bigger without touching the network (DECISIONS §13, B2). It takes the
corpus you already ingested (the *seed*: articles indexed from their page, with their raw HTML), copies
every article N times into a fresh database, then runs the real `extract` + `index` stages on it and
measures the result.

Each copy gets a new URL (`?nsyn=k`, hence a new id) and lightly changed HTML: the canonical-URL tags are
removed (otherwise all copies would share the seed's canonical URL and be flagged duplicates) and a unique
token `nsynkx` is added at the start of every paragraph (so content hashes differ).

| Option | Default | Description |
|---|---|---|
| `--synthetic xN …` | required | Multiplication factors, e.g. `--synthetic x1 x10 x100`. `x10` and `10` are equivalent. |
| `--skip-extract` | off | Write the copies directly as extracted documents and run only `index`. No raw files, much faster: use it for the biggest factors (×1000). |
| `--seed-db FILE` | `settings.db_path` | Database holding the seed corpus. |
| `--seed-raw-dir DIR` | `settings.raw_dir` | Raw layer of the seed corpus. |
| `--max-seed N` | all | Use at most N seed articles. |
| `--work-dir DIR` | `data/bench/synthetic` | Where the synthetic databases are built (`x10/`, `x100/`…). Wiped before each factor. |
| `--keep` | off | Keep the synthetic databases after measuring (to inspect or search them with `--db`). |
| `--repeat N` | `5` | Runs of the query set per factor, after a warm-up pass. |
| `--results-dir DIR` | `settings.results_dir` | Where the report goes. |
| `--config TOML` | — | Settings used by the replay (`extract_workers`, `batch_size`, ranking…). |
| `--log-level LEVEL` | `WARNING` | Log verbosity. |

Per factor, the report (`bench/results/synthetic__<timestamp>.json` and `.md`) gives: articles, indexed /
duplicate / rejected / dead counts, extract and index throughput, pipeline throughput
(indexed / (extract + index wall time)) and the matching **capacity in articles/day**, database and raw sizes,
and **search latency** p50 / p95 / max over a fixed query set (10 generic news queries + 10 taken from seed
titles) using the full ranking path. Fetching is not included: its rate is set by politeness
(≥ 1 s between requests per host), not by the machine.

Reading the numbers: small factors include the start-up cost of the extraction process pool, so throughput
stabilizes from ×10 on. In extract mode the raw layer is copied N times: ×100 on a 500-article seed is roughly
50 000 files and a few hundred MB (a warning is logged above 200 000 articles). Exit code `2` if the seed
database is missing or holds no usable article.

### Environment variable

| Variable | Use |
|---|---|
| `NEWSEARCH_CRASH_AFTER=N` | **Testing only.** The process kills itself (SIGKILL) right after its N-th committed transaction, to prove that a crash loses and duplicates nothing. |

---

## 5. Configuration reference

A config is a TOML file. The ones shipped in `bench/configs/` are `feeds_5.toml` (one feed per category) and
`feeds_20.toml` (four per category, the reference config).

```toml
name = "feeds_20"              # optional; defaults to the file name. Used in report file names.

[settings]                     # optional; any key of the table below
min_host_delay_s = 1.0

[[feeds]]                      # one block per feed, at least one
name = "BBC News - World"      # required: display name (shown in search results)
url = "https://feeds.bbci.co.uk/news/world/rss.xml"   # required: RSS or Atom URL
category = "politics"          # required: politics | business | tech | health | sport
```

Validation (the run refuses to start otherwise): at least one feed; `name`, `url` and `category` on every
feed; a known category; no feed URL twice; no unknown key in `[settings]` (a typo is an error, not a silent
default).

**Precedence:** command-line option > `[settings]` of the config > built-in default.
Paths are relative to the directory you run the command from.

### Settings

| Setting | Default | Description |
|---|---|---|
| **Storage** | | |
| `db_path` | `data/newsearch.db` | SQLite file holding the state, the documents, the search index, the attempts log and the runs. |
| `raw_dir` | `data/raw` | Raw layer: one gzip file per fetched page. |
| `log_dir` | `data/logs` | One JSON-lines log file per run. |
| `results_dir` | `bench/results` | Run reports (`.json` + `.md`). |
| **Politeness** | | |
| `user_agent` | `newsearch-bot/0.1 (+repo URL)` | Sent with every request. robots.txt rules are matched for the `newsearch-bot` token. |
| `min_host_delay_s` | `1.0` | Minimum time between the starts of two requests to the same host. A robots.txt `Crawl-delay` can only make it longer. |
| `max_in_flight` | `16` | Maximum concurrent requests, all hosts together. |
| `robots_ttl_s` | `86400` | How long a host's robots.txt stays cached in a run. An unreachable robots.txt is retried after 30 s. |
| **Timeouts and limits** | | |
| `connect_timeout_s` | `5.0` | Time allowed to open a connection. |
| `read_timeout_s` | `10.0` | Maximum silence while reading a response. |
| `total_timeout_s` | `20.0` | Hard deadline for a whole request, download included. |
| `max_body_bytes` | `5000000` | Larger responses are abandoned (`too_large`, permanent). |
| **Retries** | | |
| `max_attempts` | `5` | Failed attempts allowed per stage for transient errors; the last one makes the article `dead`. |
| `backoff_base_s` | `5.0` | Retry delay = random value in `[0, min(cap, base × 2^(attempt−1))]` ("full jitter"). A server's `Retry-After` is used instead when it is longer. |
| `backoff_cap_s` | `300.0` | Upper bound of the retry delay. |
| `breaker_threshold` | `5` | Consecutive transient failures after which a host is paused for the rest of the run. |
| `max_wait_s` | `60.0` | Per stage, maximum idle time waiting for retries scheduled soon (same as `--max-wait`). |
| **Extraction** | | |
| `extract_workers` | `4` | Size of the extraction process pool. |
| `extract_timeout_s` | `10.0` | Maximum time to extract one page (`extract_timeout`, transient). |
| `min_text_chars` | `200` | Extracted texts shorter than this are `thin_content`. Also the minimum length of an RSS summary used as fallback. |
| `batch_size` | `200` | Articles claimed per round by `extract` and `index` (`fetch` claims everything that is due). |
| **Ranking** | | |
| `title_weight` | `5.0` | BM25 weight of the title column. |
| `body_weight` | `1.0` | BM25 weight of the body column. |
| `recency_floor` | `0.5` | Minimum recency factor: an old article keeps at least this share of its relevance. `1.0` disables recency. |
| `half_life_hours` | `48.0` | Age at which the recency bonus is halved. |

---

## 6. What is on disk

```
data/                                  created by the pipeline, git-ignored
├── newsearch.db  (+ -wal, -shm)       SQLite in WAL mode: you can search while an ingest is running
├── newsearch.db.lock                  held by a running ingest (one ingest per database at a time)
├── raw/ab/ab12…ef.html.gz             raw layer, one file per fetched page
├── logs/<run_id>.jsonl                one JSON log file per run
└── bench/synthetic/x<N>/              temporary B2 databases (deleted unless --keep)
bench/results/<config>__<run_id>.json  run reports (also stored in the `runs` table)
bench/results/<config>__<run_id>.md
```

| Table | One row per | Content |
|---|---|---|
| `feeds` | feed | URL, category, ETag / Last-Modified, last status, consecutive failures |
| `articles` | article | URL (normalized and as fetched), host, title, dates, **status**, attempts, next attempt, errors, content hash, duplicate of… |
| `documents` | extracted article | title and text (the content of the search index) |
| `articles_fts` | indexed article | SQLite FTS5 index (Porter stemming) over `documents` |
| `attempts` | attempt of any stage | run, stage, outcome, error class, HTTP status, duration, bytes |
| `attempts_v` | (view) | `attempts` + the host, taken from the article or the feed |
| `runs` | run | config, start/end, status, JSON summary |

---

## 7. Tests

```bash
uv run pytest -q                                # everything (~30 s)
uv run pytest -q tests/test_search.py           # one file
uv run pytest -q -k robots                      # tests whose name contains "robots"
```

No test uses the internet: `tests/helpers.py::FakeSite` starts local HTTP servers, one per simulated host,
which can be told to fail, be slow, answer `429` with `Retry-After`, return `304`, serve a robots.txt, etc.

| File | Covers |
|---|---|
| `test_urls.py` | URL normalization and article identity |
| `test_config_errors.py` | config loading and validation, error classification, backoff, retry policy |
| `test_store.py` | queue, guarded transitions, atomic indexing, foreign keys, SQL injection |
| `test_logs.py` | JSON log format |
| `test_http.py` | politeness spacing, parallel hosts, robots.txt, error mapping, Retry-After, circuit breaker, 304 |
| `test_ingest_stages.py` | discover and fetch end to end: idempotence, duplicates, dead letters, fallback, robots |
| `test_search.py` | query sanitization and ranking |
| `test_pipeline_e2e.py` | full pipeline + search, second run changes nothing, stage replay, CLI |
| `test_bench_synthetic.py` | factors, copy ids, HTML/text perturbation, B2 runs in both modes, CLI |
| `test_reset_lock.py` | `reset` (confirmation, `--with-raw`, refusal while an ingest runs), one ingest per database |
| `test_docstrings.py` | code convention: every definition under `src/` has a docstring |

---

## 8. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `uv: command not found` | Close and reopen the terminal after installing uv. |
| `no database at data/newsearch.db` | Run `uv run newsearch ingest` first, or pass `--db` / `--config` pointing at the database you used. |
| A config is refused (`unknown settings`, `unknown category`…) | Fix the TOML: see the validation rules in [§5](#5-configuration-reference). |
| A feed appears in `unhealthy_feeds` | Its URL changed or the site is down. Check it (tutorial step 7) and replace the URL. |
| Many `rejected` with `thin_content` | The site renders its text with JavaScript or is paywalled: the RSS summary is used when long enough; otherwise remove the feed. |
| Many `robots_disallow` | The site forbids crawlers on these pages. This is respected on purpose. |
| A run seems to "hang" at the end | A stage is waiting for retries scheduled within `--max-wait` seconds. Use `--max-wait 0` to leave them for the next run. |
| `another ingest is already running on …` / `an ingest is running on …` | One ingest at a time per database. Wait for it, stop it (Ctrl-C), or use another `--db`. A killed ingest releases its lock automatically. |
| `search` finds nothing for an obvious word | Check `uv run newsearch stats`: articles must be `indexed`. If they are `fetched` or `extracted`, the run was interrupted: run `ingest` again. |

---

## 9. Repository layout

```
src/newsearch/
├── cli.py              command line (entry point of `uv run newsearch`)
├── config.py           TOML configs and settings
├── context.py          per-run state shared by the stages (+ crash injection)
├── search.py           query sanitization + ranking (BM25 × recency)
├── pipeline/           the ingestion pipeline
│   ├── main.py         runs the stages in order: run id, signals, run report
│   ├── discover.py     feeds → discovered
│   ├── fetch.py        discovered → fetched (raw layer)
│   ├── extract.py      fetched → extracted / duplicate (trafilatura, process pool)
│   ├── index.py        extracted → indexed (FTS5)
│   └── stages.py       shared blocks: queue loop, retry policy, deduplication
├── storage/
│   ├── store.py        SQLite schema and every database operation
│   └── lock.py         one ingest per database (OS file lock)
├── benchmark/
│   └── synthetic.py    B2: offline replay of a multiplied corpus (`bench --synthetic`)
├── monitoring/
│   ├── logs.py         JSON-lines logging
│   └── metrics.py      run report (JSON + markdown)
└── utils/
    ├── errors.py       error classes, backoff, retry decision
    ├── http.py         polite async HTTP client (lanes, robots.txt, circuit breaker)
    ├── raw.py          raw layer read/write
    ├── urls.py         URL normalization, article ids, host keys
    └── util.py         UTC timestamps
tests/                  pytest suite (offline)
bench/configs/          feed lists        bench/results/   run reports
DECISIONS.md            design decisions
```
