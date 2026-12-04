# DECISIONS — News search engine MVP

> Status: **final for the MVP** (v1, 2026-12-03). Each section states the decision, the reason, and what was rejected.
> Angle: **data engineering**. The search side is kept deliberately simple; the pipeline is the product.

## 0. Goal and success criteria

Build a reliable, observable, re-runnable ingestion pipeline that feeds a small search engine: a user types any query and gets back a ranked list of relevant articles (title, link, source, date).

The MVP is "done" when:

| Criterion | How it is checked |
|---|---|
| Any query returns results without crashing (including `C++`, `AT&T`, `"`, empty) | `tests/` search suite |
| Running the pipeline twice changes nothing | idempotence test: same row counts, 0 re-fetched articles |
| A kill -9 mid-run, then restart, loses nothing and duplicates nothing | crash test with invariant checks |
| One failing host never blocks the others | fault-injection test |
| Every run produces a metrics report | `bench/results/*.json` + `.md` |
| Relevance is sane | hand-judged set of ~15 queries, top-5 checked (reported in README) |

## 1. Sources

- **20 English RSS feeds** in the reference config: 5 categories (politics, business, tech, health, sport) × 4 feeds, chosen among **non-paywalled** outlets (BBC, Guardian, NPR, Al Jazeera, Ars Technica, The Verge…). Every feed URL is verified when the config is written.
- Feeds are declared in **TOML** config files under `bench/configs/` (read with stdlib `tomllib`). Each feed has `url`, `category`, `name`.
- Each article page is fetched for its full text.
- **Conditional GET on feeds** (`ETag` / `If-Modified-Since`): an unchanged feed costs one `304`.
- **Fallback:** if the article page cannot be used (robots disallow, permanent 4xx, thin extraction), the RSS `content:encoded` / `description` is indexed instead when it is ≥ 200 chars, flagged `text_source = feed_summary`.
- Not covered: crawling beyond the configured feeds, paywall bypass, JavaScript rendering.

## 2. Politeness

- **robots.txt** is respected for feeds and article pages, parsed with `protego` (supports wildcards and `Crawl-delay`; stdlib `urllib.robotparser` does not handle wildcards). Cached per host for 24 h.
  - robots.txt `4xx` → allow all; `5xx` / unreachable → nothing is fetched from the host (RFC 9309 full disallow), raised as the *transient* error `robots_unavailable`: articles are retried later, never rejected, and the failures count toward the circuit breaker.
- **Minimum delay per host = max(1 s, Crawl-delay)**. Requests to one host are serialized.
- `429` / `503` with `Retry-After` → honored (the host lane sleeps).
- Identifying User-Agent: `newsearch-bot/0.1 (+https://github.com/MathiasNourry/search-engine-project)`.

## 3. Execution model — the database is the queue

- Each stage is a loop: *claim eligible rows* (`status = <stage input> AND next_attempt_at <= now`) → process → **commit state + data in one transaction**.
- No "in-progress" status is ever persisted: a step that did not commit did not happen. A kill leaves nothing stuck.
- Guarantee: **at-least-once processing + idempotent writes = effectively-once**.
- Stages:

| Stage | Input status → output status | Nature | Concurrency |
|---|---|---|---|
| `discover` | feeds → `discovered` | I/O | async, one lane per host |
| `fetch` | `discovered` → `fetched` (raw HTML written) | I/O | async, one lane per host, global cap 16 in flight |
| `extract` | `fetched` → `extracted` | CPU | batch, process pool (keeps the event loop free) |
| `index` | `extracted` → `indexed` | DB | batch |

- `ingest` runs all stages in order; `ingest --stage X` runs a single one (replay).
- Async stack: **asyncio + httpx.AsyncClient**. Per-host lane = lock + last-request timestamp; cross-host parallelism is the throughput lever.

## 4. Article identity and idempotence

- **`article_id = sha256(normalize(url))`**, where `normalize` = lowercase scheme/host, force `https`, drop default port, drop fragment, drop tracking params (`utm_*`, `fbclid`, `gclid`, `ocid`, `cmpid`…), sort remaining query params, strip trailing slash (except root), drop AMP variants.
- Writes are upserts (`INSERT … ON CONFLICT DO NOTHING` at discovery, conditional `UPDATE … WHERE status = <expected>` at each transition).
- **Article updates: the first version is frozen.** An indexed article is never re-fetched or re-indexed. Re-indexing on content change is deferred: it would create near-duplicates that exact dedup cannot handle, so it only makes sense once SimHash exists (perspective, §7).

## 5. Raw layer (bronze)

- The fetch stage writes the response body to `data/raw/<id[:2]>/<id>.html.gz` (write to temp file → atomic rename) **before** committing `fetched`. A crash between the two leaves an orphan file that the retry overwrites: harmless.
- Why: decouples ingestion from extraction (re-extract without re-fetching), makes extraction/indexing benchmarks offline and reproducible, and feeds the synthetic scale benchmark.
- Cost: ~20 KB per article compressed.

## 6. Fault tolerance

- **Error classes**
  - *Transient* — timeout, connection error, `5xx`, `429` → retry.
  - *Permanent* — `404`/`410`/other `4xx`, robots disallow, non-HTML content type, body > 5 MB, thin content → terminal immediately (or feed-summary fallback, §1). No retries wasted.
- **Durable retries:** `attempts` and `next_attempt_at` are stored in the DB. Backoff `5 s × 2^n` with full jitter, capped at 5 min. **After 5 failed attempts → `dead`.** A run waits for deferred retries up to `--max-wait` (default 60 s); anything still deferred is picked up by the next run.
- **Host circuit breaker:** 5 consecutive transient failures on a host → host paused for the rest of the run; its pending items are left untouched (no attempt counted).
- **Timeouts everywhere:** connect 5 s, read 10 s, total 20 s per request; max body 5 MB; per-article extraction timeout 10 s (process pool).
- **Graceful shutdown** on SIGINT/SIGTERM: stop claiming, finish the current transaction, write the run summary.
- **Requeue:** `requeue --status dead` resets dead items for another chance.

### Article state machine

```
discovered ──► fetched ──► extracted ──► indexed               (success path)
     │            │
     │            └──► duplicate   (canonical URL or content hash, checked at extraction)   terminal
     ├──► extracted (text_source = feed_summary)   permanent error + usable RSS summary (fallback)
     ├──► rejected  (permanent: robots / 4xx / not_html / too_large / thin, no usable summary)   terminal
     └──► dead      (transient errors, attempts exhausted; `dead_from` remembers the stage)    terminal
```
Transient failures keep the item in its current status with `attempts += 1` and a future `next_attempt_at`.

## 7. Deduplication (exact)

Three levels, each recorded (never silently dropped) so the duplicate rate is measurable:

1. **Normalized URL** → same `article_id` at discovery (two feeds linking the same article = one row).
2. **Canonical URL** (`<link rel=canonical>`, read at extraction) → if it maps to another existing article: `duplicate`, `dup_of = <id>`.
3. **Content hash** = `sha256(NFKC + lowercase + collapsed whitespace of extracted text)`, unique index → collision: `duplicate`.

*Could (if time):* compute a 64-bit **SimHash** per article and **report** the near-duplicate rate (wire stories republished by several outlets) without filtering on it. Filtering on SimHash and re-indexing updated articles come together as the next step.

## 8. Storage and search — SQLite + FTS5, one file

**Decision: a single SQLite database (`data/newsearch.db`, WAL mode) holds both the pipeline state and the FTS5 full-text index.**

- The status change to `indexed` and the FTS insert are **one transaction** → index and state cannot diverge, which makes the crash test pass by design.
- Ships with Python (no dependency), in-process, nothing to install or run, persisted to a local file, incremental inserts, WAL allows searching during ingestion.
- Accepted limits: BM25 `k1=1.2, b=0.75` not tunable; one writer at a time; ceiling to be measured by the scale benchmark.
- **One writer, enforced:** an ingest holds an OS file lock on `<db>.lock` for the whole run (released by the OS even on SIGKILL). A second ingest on the same database, or a `reset`, is refused while it is held.

Rejected:
- **DuckDB FTS** — a single pip wheel (not heavy), but its FTS index is rebuild-only up to v1.4 LTS (incremental mode only arrived in 2.0) and it adds a dependency for no gain here. Kept for the scale projection as an analytics layer (it can read SQLite files / Parquet exports).
- **Tantivy** — fast, but a second store means a two-phase write between state and index.
- **bm25s / Whoosh** — in-memory only / unmaintained.

### Data model

| Table | Content |
|---|---|
| `feeds` | url, name, category, etag, last_modified, last_fetched_at, last_status, consecutive_failures |
| `articles` | id (int, FTS rowid), article_id (sha256, unique), url, canonical_url, feed_id, host, title, published_at, published_at_source, discovered_at, fetched_at, extracted_at, indexed_at, status, attempts, next_attempt_at, last_error, text_source, content_hash (unique), word_count, dup_of, simhash |
| `attempts` | article_id, run_id, stage, attempt, started_at, duration_ms, outcome, error_class, http_status (event log → latency and failure metrics) |
| `runs` | run_id, config, started_at, ended_at, summary_json |
| `articles_fts` | FTS5(title, body), `tokenize = 'porter unicode61'`, rowid = `articles.id` |

The full text is stored for indexing only (FTS + raw layer); only metadata is served.

## 9. Ranking

```
score = bm25(articles_fts, title_w=5.0, body_w=1.0) × (α + (1 − α) · 2^(−age_hours / half_life))
α = 0.5   half_life = 48 h   (configurable)
```
- FTS5's `bm25()` is negative (lower = better): the sign is flipped first.
- **Two-phase ranking:** FTS5 returns only the **top 500 candidates by BM25** (`CANDIDATES` in `search.py`, a code constant), then the recency factor re-ranks them in Python (no dependency on SQLite's optional math functions). Results are exact when a query matches ≤ 500 articles. Beyond that, an article ranked past 500 by BM25 is never considered, even if it is very fresh. Since the recency factor is between 0.5 and 1, it can at most double an article's relative weight, so only a candidate with at least half the BM25 of a top-k result could have been missed.
- The `α` floor keeps relevance dominant: a strong two-week-old match still beats a weak fresh one.
- `published_at` precedence: RSS `pubDate` → trafilatura metadata → `fetched_at` (source recorded).
- **Query sanitization:** every user token is quoted (FTS5 syntax can never break), implicit AND; zero results → automatic OR fallback.
- `--sort recency` option (newest first, applied to the same 500 candidates). Results: title, link, source, published date, score.
- Not covered: embeddings, learning to rank.

## 10. Extraction

- **trafilatura** on the stored raw HTML (never `trafilatura.fetch_url`: our fetcher owns timeouts and politeness).
- Extracted: main text, title, date, canonical URL.
- `< 200 chars` → thin → feed-summary fallback or `rejected`.

## 11. Observability

- **Structured JSON logs** (stdlib `logging` + JSON formatter) to stderr and `data/logs/<run_id>.jsonl`; every line carries `run_id`, `stage`, `article_id`, `host`.
- **Run summary** at the end of each run → `runs` table + `bench/results/<config>__<run_id>.{json,md}`.
- Metrics:
  - throughput per stage (items/s, wall time)
  - failure rate by error class; retries; dead count
  - duplicate rate per level (URL / canonical / content), + near-duplicate rate if SimHash is done
  - **freshness lag** = `indexed_at − published_at` (p50 / p95); discovery lag = `discovered_at − published_at`
  - per-host latency p50 / p95, bytes fetched, `304` rate on feeds
  - extraction yield (avg words, thin rate, feed-summary fallback rate), robots-blocked rate
- `stats` command prints the current state distribution and the last run summary.

## 12. Interface — CLI only

```
uv run newsearch ingest --config bench/configs/feeds_20.toml [--stage discover|fetch|extract|index] [--max-wait 60]
uv run newsearch search "query" [-k 10] [--sort relevance|recency]
uv run newsearch stats
uv run newsearch requeue --status dead
uv run newsearch reset [--with-raw] [-y]          # delete the database (+ raw layer); refused while an ingest runs
uv run newsearch bench --synthetic x1 x10 x100 [--skip-extract]   # B2 (B1 live: next)
```
argparse (stdlib). No web UI, no API.

## 13. Benchmarks — two axes: number of feeds and articles/day

| Bench | Axis | Configs | Measures |
|---|---|---|---|
| **B1 — live** | number of feeds | `feeds_5`, `feeds_20`, `feeds_50` — each run cold, then run again warm | per-stage throughput, failure/duplicate rates, freshness lag, per-host latency; warm run checks the idempotence cost (304s, 0 re-fetch) |
| **B2 — offline replay** | articles/day | raw layer replayed ×1, ×10, ×100, ×1000 (synthetic copies: new ids, lightly perturbed text) | extract + index throughput, DB size, query latency p50/p95 vs corpus size → capacity in articles/day and first bottleneck |

**B2 implementation (`newsearch bench --synthetic`):**
- **Seed:** the articles of an existing database indexed from their page (raw HTML available).
- **Copies:** copy k of each seed article gets the URL `…?nsyn=k` (new `article_id`). Its HTML has its canonical / og:url / twitter:url / `<base>` tags removed (otherwise every copy would be a canonical duplicate of the seed), and the token `nsynkx` is prepended to every paragraph (so content hashes differ). The ranking still sees realistic text, plus one rare token per copy.
- **Replay:** the real `extract` + `index` stages run through `run_ingest` on a fresh database per factor, so the metrics are the same as a live run. Pipeline throughput = indexed / (extract + index wall time); capacity = that rate × 86 400 articles/day.
- **`--skip-extract`:** copies are written as extracted documents and only `index` runs. This is for ×1000, where copying the raw layer would cost time and disk without measuring anything new about indexing and search.
- **Search latency:** the full `search()` path (top-500 BM25 + re-ranking) on a fixed query set (10 generic news queries + 10 from seed titles), repeated after a warm-up pass.
- **Out of scope:** fetch, whose rate is set by politeness, not by the machine (that's B1).

B1 depends on the live internet, so it is not reproducible; every result file records date, config and environment. B2 is reproducible and gives ARCHITECTURE.md measured numbers.

## 14. Tests (`tests/`, pytest, no live internet)

A local fixture HTTP server (stdlib `http.server` in a thread) serves fake feeds, articles and robots.txt, with injectable faults (timeout, slow, 500, 429 + Retry-After, oversized body, robots disallow).

| Suite | Asserts |
|---|---|
| Search | expected doc in top 3 for known queries; special-character queries don't crash; empty result handled; recency decay ordering |
| Idempotence | second run: same counts, 0 article fetches, feeds answer 304 |
| Crash | subprocess killed with SIGKILL after N commits (`CRASH_AFTER=N` hook), restart → no duplicate ids, no impossible state, **`count(articles_fts) == count(status='indexed')`** |
| Fault tolerance | failing host → retries → `dead`, other hosts fully indexed; circuit breaker trips; Retry-After honored |
| Politeness | ≥ 1 s between requests per host (server-side timestamps); robots disallow respected |
| Unit | URL normalization, query sanitization, ranking formula, error classification |

Report: `tests/REPORT.md` generated from the pytest JUnit XML.

## 15. Scale seams (prepared for ARCHITECTURE.md)

Stages talk through the state table, and storage sits behind a small `Store` interface, so each piece can be replaced independently. The ×10 / ×100 / ×1000 projection (on the articles/day and number-of-feeds axes) is written in ARCHITECTURE.md from the B2 measurements. Working hypothesis: ×10 runs as is; at ×100 the single SQLite writer and the single fetch process break first (→ external queue, Postgres for state, dedicated search engine, DuckDB/Parquet for analytics); at ×1000 → host-partitioned crawl frontier, raw layer on object storage, sharded index.

## 16. Stack and repo conventions

- Python **3.13** pinned in `.python-version`; managed with **uv** only (`pyproject.toml` + `uv.lock` committed, `uv sync`, every command through `uv run`). No requirements.txt, no pip.
- Runtime deps: `httpx`, `feedparser`, `trafilatura`, `protego`. Dev: `pytest`.
- Layout: `src/newsearch/`, `tests/` (pytest convention), `bench/configs/`, `bench/results/`, `data/` (git-ignored).
- All timestamps UTC, ISO 8601.

## 17. Deliberately left out

Embedding search, web UI / API, multilingual, distributed execution, JavaScript rendering, paywall bypass, article update tracking (frozen first version), scheduler/daemon (cron's job), serving full text (titles + links + metadata only).

## 18. Priorities within the 4 h budget

- **Must:** async fetch with per-host lanes, robots, extraction, SQLite/FTS5 single transaction, durable retries + dead state, JSON logs + run summary, idempotence and crash tests, B1 on 2 configs.
- **Should:** raw layer replay, feed-summary fallback, circuit breaker, conditional GET, B2 up to ×100, `feeds_50`.
- **Could:** SimHash near-duplicate reporting, B2 ×1000, `--sort recency`.
