# ARCHITECTURE — measured baseline and scaling path

> Status: **iteration 1**. Compiles the first live benchmark (B1: cold and warm runs on `feeds_5` and
> `feeds_20`). The ×10 / ×100 / ×1000 projections in §6 are a first draft, to be refined with B2
> (`bench --synthetic`) and longer observation runs (§7).

Contents: [1. Current architecture](#1-current-architecture) · [2. Benchmark protocol](#2-benchmark-protocol-b1-live) ·
[3. Results](#3-results) · [4. Findings](#4-findings) · [5. Bottleneck model](#5-bottleneck-model) ·
[6. Scaling projection (draft)](#6-scaling-projection-draft) · [7. Next iterations](#7-next-iterations)

---

## 1. Current architecture

One process, one SQLite file, one raw directory (details in [README §1](README.md#1-how-it-works) and
[DECISIONS.md](DECISIONS.md)).

```mermaid
flowchart LR
    subgraph proc["newsearch ingest — 1 process"]
        D["discover<br/>async, 1 lane / host"] --> F["fetch<br/>async, 1 lane / host<br/>≥ 1 s between requests"]
        F --> E["extract<br/>trafilatura, 4-process pool"]
        E --> I["index<br/>FTS5, same txn as state"]
    end
    RSS[(RSS feeds)] --> D
    F -- gzip --> RAW[(data/raw/)]
    RAW --> E
    D & F & E & I <--> DB[("SQLite WAL<br/>articles = queue<br/>documents + FTS5<br/>attempts, runs")]
    DB --> S["newsearch search<br/>BM25 top-500 × recency"]
```

What bounds each stage, by design:

| Stage | Bounded by | Knob |
|---|---|---|
| discover / fetch | politeness: ≥ `min_host_delay_s` (1 s) between two requests to a host; `max_in_flight` (16) overall | number of distinct hosts, delay |
| extract | CPU: `extract_workers` (4) processes | workers, machine |
| index | SQLite: one writer, one commit per article | batching, engine |
| search | FTS5 + re-ranking of ≤ 500 candidates | corpus size |

---

## 2. Benchmark protocol (B1, live)

| | |
|---|---|
| Date | 2026-12-04, between 00:59 and 01:05 UTC |
| Machine | Linux 6.8 x86_64 · Python 3.13.18 · SQLite 3.54.1 (CPU count not recorded in run reports, see §7) |
| Settings | defaults for every setting (1 s per host, 16 in flight, 4 extract workers, 5 attempts) |
| Configs | `feeds_5` (1 feed per category, 5 publishers) · `feeds_20` (4 feeds per category, 12 publishers) |

Procedure, in this order:

1. **feeds_5 cold**: `reset --with-raw`, then `ingest` → [`feeds_5__20261204T005959Z-d73a`](bench/results/feeds_5__20261204T005959Z-d73a.md)
2. **feeds_5 warm**: `ingest` again on the populated DB → [`feeds_5__20261204T010044Z-f7c5`](bench/results/feeds_5__20261204T010044Z-f7c5.md)
3. **feeds_20 cold**: `reset --with-raw`, then `ingest` → [`feeds_20__20261204T010124Z-6ec2`](bench/results/feeds_20__20261204T010124Z-6ec2.md)
4. **feeds_20 warm**: `ingest` again → [`feeds_20__20261204T010512Z-a8d7`](bench/results/feeds_20__20261204T010512Z-a8d7.md)

*Cold* = empty database and raw layer: every article is new. *Warm* = same config re-run on the populated
database a few seconds later: measures the cost of re-running (idempotence, conditional GET).

---

## 3. Results

### 3.1 Runs at a glance

| Run | Wall time | Feeds ok / 304 | Entries seen | New articles | Fetched | Indexed | Rejected | Duplicates | Bytes downloaded |
|---|---|---|---|---|---|---|---|---|---|
| feeds_5 cold | **41.6 s** | 5 / 0 | 134 | 134 | 134 | 133 | 1 | 0 | 50.6 MB |
| feeds_5 warm | **1.2 s** | 3 / 2 | 94 | 0 | 0 | 0 | 0 | 0 | 0.07 MB |
| feeds_20 cold | **217.8 s** | 20 / 0 | 617 | 591 | 566 | 543 | 47 | 1 | 192.9 MB |
| feeds_20 warm | **4.2 s** | 15 / 5 | 482 | 0 | 0 | 0 | 0 | 0 | 0.76 MB |

No feed failed, no article died, no host was paused, no `429` was received. Every run ended with
`index_consistent = true` (FTS documents = indexed articles). The totals after each warm run equal those
of the cold run before it (133 / 0 / 1 for feeds_5, 543 / 1 / 47 for feeds_20).

### 3.2 Where the time goes (cold runs)

| Stage | feeds_5: wall | share | throughput | p50 / p95 per item | feeds_20: wall | share | throughput | p50 / p95 per item |
|---|---|---|---|---|---|---|---|---|
| discover | 1.17 s | 2.8 % | 4.3 feeds/s | 1056 / 1143 ms* | 4.19 s | 1.9 % | 4.8 feeds/s | 1306 / 4078 ms* |
| **fetch** | **38.21 s** | **91.8 %** | 3.5 art/s | 116 / 531 ms | **204.49 s** | **93.9 %** | 2.8 art/s | 31 / 369 ms |
| extract | 2.03 s | 4.9 % | 65.6 art/s | 47 / 87 ms | 8.44 s | 3.9 % | 64.5 art/s | 51 / 101 ms |
| index | 0.17 s | 0.4 % | 801 art/s | 0.29 / 0.69 ms | 0.59 s | 0.3 % | 922 art/s | 0.23 / 0.51 ms |

\* *discover latency includes the wait for the host lane (robots.txt request + politeness delay), not only
the request itself: see finding F7.*

### 3.3 Fetch per host (feeds_20 cold)

| Host | Articles fetched | Share | Latency p50 / p95 (ms) | Lane time at 1 req/s |
|---|---|---|---|---|
| **www.bbc.co.uk** (4 feeds) | **204** | **36 %** | 17 / 54 | **≈ 204 s** |
| www.theguardian.com (4 feeds) | 128 | 23 % | 30 / 166 | ≈ 128 s |
| www.sciencedaily.com | 60 | 11 % | 332 / 435 | ≈ 60 s |
| www.cnbc.com | 30 | 5 % | 51 / 89 | ≈ 30 s |
| www.npr.org (3 feeds) | 28 | 5 % | 374 / 709 | ≈ 28 s |
| www.espn.com | 26 | 5 % | 69 / 132 | ≈ 26 s |
| arstechnica.com | 20 | 4 % | 124 / 143 | ≈ 20 s |
| techcrunch.com | 20 | 4 % | 35 / 49 | ≈ 20 s |
| www.skysports.com | 20 | 4 % | 112 / 669 | ≈ 20 s |
| www.statnews.com | 20 | 4 % | 66 / 132 | ≈ 20 s |
| www.theverge.com | 10 | 2 % | 41 / 103 | ≈ 10 s |
| *(robots.txt disallow)* | 25 not fetched | — | — | — |

On feeds_5 the busiest host was also the BBC, with 38 articles out of 134.

### 3.4 Content quality and deduplication (cold runs)

| | feeds_5 | feeds_20 |
|---|---|---|
| Rejected | 1 (0.7 %): 1 thin page | 47 (8.0 % of new articles): 25 robots.txt disallow + 22 thin pages |
| Feed-summary fallback | 0 | 2 thin pages indexed from their RSS summary |
| Average words per indexed article | 756 | 877 |
| Downloaded HTML per article | ≈ 378 KB | ≈ 341 KB |
| URL-level duplicates (entry already known) | 0 % | 4.2 % (26 / 617): the same article in several feeds |
| Document-level duplicates | 0 | 1 (canonical URL), 0.2 % |

### 3.5 Freshness (cold runs)

| | feeds_5 | feeds_20 |
|---|---|---|
| Freshness lag p50 / p95 (`indexed_at − published_at`) | 9.4 h / 32.8 h | 24.4 h / 673 h (28 days) |
| Discovery lag p50 / p95 (`discovered_at − published_at`) | 9.4 h / 32.8 h | 24.3 h / 673 h |
| Time added by the pipeline (freshness − discovery lag, p50) | ≈ 0.6 min | ≈ 3.6 min |

### 3.6 Warm vs cold

| | feeds_5 cold → warm | feeds_20 cold → warm |
|---|---|---|
| Wall time | 41.6 s → 1.2 s (−97 %) | 217.8 s → 4.2 s (−98 %) |
| Bytes downloaded | 50.6 MB → 0.07 MB (−99.9 %) | 192.9 MB → 0.76 MB (−99.6 %) |
| Article requests | 134 → 0 | 591 → 0 |
| Feeds answering 304 | 2 / 5 (40 %) | 5 / 20 (25 %) |
| Warm time spent in discover | 1.11 s of 1.17 s | 4.16 s of 4.21 s |

---

## 4. Findings

**F1. Fetching is the cost of a run.** 92 % (feeds_5) and 94 % (feeds_20) of a cold run is spent downloading
pages. Extraction is 4–5 %, indexing under 0.5 %.

**F2. Fetch time = the busiest host's queue, not the number of articles.** With 1 request per second per
host, the stage lasts as long as the host with the most articles: 38 BBC articles → 38.2 s (feeds_5),
204 BBC articles → 204.5 s (feeds_20). The 4 BBC feeds all link to `www.bbc.co.uk`, so they share a single
lane and hold 36 % of the articles. Spread evenly over the 11 fetched hosts, the same 566 pages would take
≈ 52 s: host skew costs ≈ 4×. Observed throughput (2.8 art/s) is a quarter of the politeness ceiling
(11 hosts × 1 req/s). Note that Guardian (4 feeds) and NPR (3 feeds) also share one host each.

**F3. The machine is far from its limits.** Extraction holds ≈ 65 articles/s with 4 workers (≈ 50 ms per
page at p50, ≈ 100 ms at p95), the same on both configs. Indexing runs at 800–900 articles/s, committing every
article in its own transaction. Neither stage is close to being the bottleneck at this volume: B2 will
measure where they stop scaling.

**F4. Re-running is cheap and changes nothing.** Warm runs cost 1.2 s and 4.2 s, download 99.6–99.9 % fewer
bytes, make zero article requests, and leave every count unchanged with a consistent index. Their remaining
cost is entirely discover. Only 25–40 % of feeds answered `304`: the others returned the full feed
(no validators, or a feed that changes on every request), which is downloaded and parsed for nothing new. The
4.2 s of the feeds_20 warm run are the 4 BBC feeds queued on `feeds.bbci.co.uk` (≈ 1 s each).

**F5. Content losses are visible and explained.** feeds_20 rejected 8 % of new articles:
- **25 robots.txt disallows:** Al Jazeera is the only configured publisher missing from the fetch host table, so it is the likely source. To confirm with the query below.
- **22 thin pages:** under 200 characters extracted, likely JavaScript-rendered pages or video pages. 2 more were saved by the RSS-summary fallback.

Cross-feed URL duplicates are 4.2 %. Document-level duplicates are rare (one canonical match).

```sql
SELECT host, reject_reason, COUNT(*) FROM articles WHERE status = 'rejected' GROUP BY 1, 2 ORDER BY 3 DESC;
```

**F6. On a cold run, "freshness lag" measures the age of the feed backlog, not the pipeline.** Discovery lag
and freshness lag differ by 0.6–3.6 minutes: that is all the pipeline adds. The 24 h median and 28-day p95 on
feeds_20 come from items that were already old when first seen (some feeds keep weeks of items). In steady
state, freshness lag ≈ polling interval + a few minutes, which only periodic warm runs can measure (§7).

```sql
SELECT f.name, COUNT(*) AS n,
       ROUND(AVG((julianday(a.indexed_at) - julianday(a.published_at)) * 24), 1) AS avg_lag_h
FROM articles a JOIN feeds f ON f.id = a.feed_id WHERE a.status = 'indexed'
GROUP BY f.name ORDER BY avg_lag_h DESC;
```

**F7. Two measurement caveats in the current reports:**
- **Discover latency includes the lane wait:** the robots.txt request plus the 1 s politeness delay, and up to 4 s when several feeds share a host. That is why its p50 is ≈ 1 s. Fetch already records request time only; discover should do the same.
- **The run reports don't record the CPU count,** which is needed to compare extraction numbers across machines.

---

## 5. Bottleneck model

From F2, with `n_h` articles to fetch on host `h` and `d_h = max(min_host_delay_s, Crawl-delay)`:

```
T_fetch ≈ max_h (n_h × d_h)                 (+ one robots.txt request per host)
throughput_fetch ≤ min( Σ_h 1/d_h , max_in_flight / mean_request_time )
T_extract ≈ N / (≈ 16 art/s per worker)     (measured: 4 workers ≈ 65 art/s)
T_index ≈ N / (≈ 850 art/s)                 (one transaction per article)
```

| Config | max_h n_h | Predicted T_fetch | Measured |
|---|---|---|---|
| feeds_5 | 38 (BBC) | ≈ 38 s | 38.2 s |
| feeds_20 | 204 (BBC) | ≈ 204 s | 204.5 s |

The ceiling from `max_in_flight` = 16 is far away: with a mean request time of ≈ 100 ms, 16 slots would
sustain ≈ 160 requests/s. At this scale, the run time is set by how articles spread across hosts.

---

## 6. Scaling projection (draft)

The two benchmark axes are the **number of feeds** and **articles per day**. Assumptions for this draft,
to be checked:

- **Feed size:** ≈ 30 entries per feed (feeds_20: 617 entries / 20 feeds).
- **Host spread:** new feeds bring new hosts, so the busiest host keeps ≈ 200 articles per cold run; this is optimistic.
- **Machine numbers:** extract ≈ 65 art/s and index ≈ 850 art/s, both from §3.2. B2 will replace these with measured values.

| Scale | Feeds | Articles per cold run | Fetch (single process, polite) | Extract (4 workers) | Index | First component to give way |
|---|---|---|---|---|---|---|
| ×1 | 20 | ≈ 600 | ≈ 3.5 min (host skew) | ≈ 9 s | < 1 s | — |
| ×10 | 200 | ≈ 6 000 | ≈ 3.5–10 min, if hosts grow with feeds | ≈ 1.5 min | ≈ 7 s | nothing: the MVP runs as is |
| ×100 | 2 000 | ≈ 60 000 | lanes fine; `max_in_flight` and one event loop become the cap | ≈ 15 min | ≈ 70 s | **extract CPU** and the **single SQLite writer** |
| ×1000 | 20 000 | ≈ 600 000 | needs several fetch workers with a host-partitioned frontier | ≈ 2.5 h | ≈ 12 min, plus FTS size | **everything single-node:** fetch, extract, writer, index |

First design directions, within the MVP's constraints (same stages, same state machine, same idempotent
transitions); to be detailed in the next iteration:

- **×10:** no change. Optional quick wins: record request-only latency for discover, and batch commits in `index`.
- **×100:** move extraction to a pool sized to the machine (or several), and give the queue an external store (Postgres) so several workers can claim rows (`SELECT … FOR UPDATE SKIP LOCKED`). The raw layer moves to object storage. SQLite FTS stays viable for search if B2 confirms query latency at that size.
- **×1000:** fetch workers partitioned by host (each host owned by one worker, so politeness stays local), a message queue between stages, a dedicated search engine (OpenSearch / Tantivy) fed from the silver layer, and analytics on Parquet with DuckDB.

---

## 7. Next iterations

1. **Run B2** on the feeds_20 corpus: `bench --synthetic x1 x10 x100` and `bench --synthetic x1000 --skip-extract`. This replaces the extract / index / search assumptions in §6 with measurements.
2. **Measure the real daily volume and steady-state freshness:** warm runs every hour for 24 h (`ingest` from cron) give the articles/day of feeds_20 and the freshness lag in steady state (F6).
3. **Add a `feeds_50` config** for the third point on the feeds axis.
4. **Identify the robots-blocked publisher** with the F5 query and replace or drop the feed.
5. **Fix the two measurement caveats (F7):** request-only latency for discover, and the CPU count in run reports.
6. **Mitigate host skew (F2):** e.g. order the fetch queue round-robin across hosts so short lanes finish early. This doesn't change the total time but improves freshness for small hosts. Alternatively, accept it as the price of politeness and document it.
