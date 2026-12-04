# ARCHITECTURE — measured baseline and scaling path

> Status: **iteration 2**. Compiles the live benchmark (B1: cold and warm runs on `feeds_5` and `feeds_20`) and
> the synthetic benchmark (B2: the feeds_20 corpus replayed ×1, ×10, ×100 through extract + index, and ×1000
> through index only). The ×10 / ×100 / ×1000 projection in §8 is now calibrated on measured rates; it remains a
> projection.

Contents: [1. Current architecture](#1-current-architecture) · [2. Benchmark protocols](#2-benchmark-protocols) ·
[3. Results — B1 live](#3-results--b1-live) · [4. Results — B2 synthetic](#4-results--b2-synthetic) ·
[5. Findings](#5-findings) · [6. Bottleneck model](#6-bottleneck-model) · [7. Capacity summary](#7-capacity-summary) ·
[8. Scaling projection](#8-scaling-projection) · [9. Next iterations](#9-next-iterations)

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
| extract | CPU: `extract_workers` (4) processes, plus the main process that deduplicates and writes | workers, machine |
| index | SQLite: one writer, one commit per article | batching, engine |
| search | FTS5 scoring of every matching document, then re-ranking of ≤ 500 candidates | corpus size |

---

## 2. Benchmark protocols

**Machine (all runs):** Linux 6.8 x86_64, **8 CPUs**, Python 3.13.18, SQLite 3.54.1. Default settings
everywhere (1 s per host, 16 in flight, **4 extract workers**, batch 200, 5 attempts).

### 2.1 B1: live (2026-12-04, 00:59–01:05 UTC)

| Step | Command | Report |
|---|---|---|
| 1. feeds_5 cold | `reset --with-raw`, then `ingest --config feeds_5` | [`feeds_5__20261204T005959Z-d73a`](bench/results/feeds_5__20261204T005959Z-d73a.md) |
| 2. feeds_5 warm | `ingest --config feeds_5` again | [`feeds_5__20261204T010044Z-f7c5`](bench/results/feeds_5__20261204T010044Z-f7c5.md) |
| 3. feeds_20 cold | `reset --with-raw`, then `ingest --config feeds_20` | [`feeds_20__20261204T010124Z-6ec2`](bench/results/feeds_20__20261204T010124Z-6ec2.md) |
| 4. feeds_20 warm | `ingest --config feeds_20` again | [`feeds_20__20261204T010512Z-a8d7`](bench/results/feeds_20__20261204T010512Z-a8d7.md) |

*Cold* = empty database and raw layer. *Warm* = same config re-run on the populated database a few seconds
later: measures the cost of re-running (idempotence, conditional GET). `feeds_5` = 5 publishers, `feeds_20` =
12 publishers.

### 2.2 B2: synthetic replay (2026-12-04, from 01:27 UTC)

| Step | Command | Report |
|---|---|---|
| 5. extract + index | `bench --synthetic x1 x10 x100` | [`synthetic__20261204T012722Z`](bench/results/synthetic__20261204T012722Z.md) |
| 6. index only | `bench --synthetic x1000 --skip-extract` | [`synthetic__20261204T015056Z`](bench/results/synthetic__20261204T015056Z.md) |

**Seed:** the feeds_20 corpus left by step 4, i.e. **541 articles** indexed from their page (182 MB of HTML,
337 KB per page, 30 MB once gzipped). Each factor N copies every seed article N times into a fresh database,
with a new URL and lightly perturbed HTML, then runs the real stages
([method](README.md#bench---synthetic--scale-benchmark-offline-b2)). Search latency: 20 queries
(10 generic + 10 from seed titles) × 5 runs after a warm-up pass, through the full `search()` path.

---

## 3. Results — B1 live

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

## 4. Results — B2 synthetic

### 4.1 Overview

| Factor | Mode | Articles (nominal) | Indexed | Duplicates | Extract | Index | Pipeline | Capacity | DB | Raw (gzip) |
|---|---|---|---|---|---|---|---|---|---|---|
| ×1 | extract | 541 | 541 | 0 | 92.1 art/s · 5.9 s | 975 art/s · 0.6 s | 84.0 art/s | 7.3 M/day | 6.5 MB | 30 MB |
| ×10 | extract | 5 410 | 3 862 ⚠️ | 1 548 | 78.4 art/s · 69 s | 981 art/s · 3.9 s | 52.9 art/s | 4.6 M/day | 48.7 MB | 303 MB |
| ×100 | extract | 54 100 | 37 072 ⚠️ | 17 028 | 62.3 art/s · 869 s | 994 art/s · 37 s | 40.9 art/s | 3.5 M/day | 459 MB | 3.0 GB |
| ×1000 | index only | 541 000 | 541 000 | 0 | — | 731 art/s · 741 s | 731 art/s | — | 5.9 GB | — |

*Pipeline = indexed / (extract + index wall time); capacity = pipeline × 86 400. No article was rejected or died;
the index was consistent in every run. ⚠️ = part of the copies were flagged as duplicates by a benchmark defect
(§4.5): extraction ran on every copy, but indexing, search and DB size were measured on 71 % (×10) and 69 % (×100)
of the nominal corpus. The ×1000 "pipeline" figure is indexing only.*

### 4.2 Per-item latency

| Factor | Extract p50 / p95 per page | Index p50 / p95 per article |
|---|---|---|
| ×1 | 36 / 69 ms | 0.21 / 0.53 ms |
| ×10 | 44 / 79 ms | 0.20 / 0.49 ms |
| ×100 | 50 / 129 ms | 0.18 / 0.35 ms |
| ×1000 | — | 0.17 / 0.33 ms |

At the ×1 rate (92 art/s), extracting the ×100 corpus would have taken ≈ 588 s; it took 869 s (+48 %).

### 4.3 Search latency vs corpus size

| Documents in the index | Search p50 | p95 | max | Avg results (k = 10) |
|---|---|---|---|---|
| 541 | 0.30 ms | 0.50 ms | 0.56 ms | 8.5 |
| 3 862 | 0.88 ms | 2.81 ms | 3.02 ms | 10.0 |
| 37 072 | 6.03 ms | 13.38 ms | 18.19 ms | 10.0 |
| 541 000 | 48.54 ms | 111.72 ms | 134.31 ms | 10.0 |

### 4.4 Storage

| | Per article | ×100 (measured) | ×1000 (measured / extrapolated) |
|---|---|---|---|
| SQLite (metadata + text + FTS5) | 11–12.6 KB per indexed article | 459 MB for 37 072 docs | 5.9 GB for 541 000 docs |
| Raw layer (gzip) | 56 KB per page (HTML compresses ≈ 6×) | 3.0 GB for 54 100 pages | ≈ 30 GB (not written: index-only run) |

### 4.5 Validity of the B2 numbers

- **What the duplicates are:** at ×10 and ×100, the copies of **172 of the 541 seed articles** were flagged duplicates, every copy beyond the first: 1 548 = 172 × 9 and 17 028 = 172 × 99.
  - The run counters split them as **171 seeds by canonical URL** (1 539 = 171 × 9, 16 929 = 171 × 99).
  - And **1 seed by content hash** (9, 99).

  So for 171 seed pages trafilatura still finds the original canonical URL after `perturb_html` removed the `<link rel=canonical>`, `og:url`, `twitter:url` and `<base>` tags: it comes from another source in the page, not identified yet. One seed page has its text outside `<p>` elements, so its copies get no token and identical text.
- **What is still valid:**
  - **Extraction figures**, because every copy was extracted (5 410 / 54 100 attempts, all succeeded) and duplicate detection happens after extraction.
  - **Index, search and DB-size figures**, as long as you read them against the number of *indexed* documents (3 862 / 37 072), as the tables above do.
  - **×1000** is unaffected: copies are written as documents, so there's no extraction and no duplicate detection.
- **Synthetic corpus bias:** copies share their vocabulary, so a query matches exactly N times more documents at ×N. For search latency that's a worst case. A real corpus of the same size diversifies, so fewer documents match each query.

---

## 5. Findings

### From B1 (live)

**F1. Fetching is the cost of a run.** 92 % (feeds_5) and 94 % (feeds_20) of a cold run is spent downloading
pages. Extraction is 4–5 %, indexing under 0.5 %.

**F2. Fetch time = the busiest host's queue, not the number of articles.** With 1 request per second per host,
the stage lasts as long as the host with the most articles: 38 BBC articles → 38.2 s (feeds_5), 204 BBC articles
→ 204.5 s (feeds_20). The 4 BBC feeds all link to `www.bbc.co.uk`, so they share a single lane and hold 36 % of
the articles. Spread evenly over the 11 fetched hosts, the same 566 pages would take ≈ 52 s: host skew costs
≈ 4×. Observed throughput (2.8 art/s) is a quarter of the politeness ceiling (11 hosts × 1 req/s). Guardian
(4 feeds) and NPR (3 feeds) also share one host each.

**F3. At live volume, the machine is far from its limits.** Extraction holds ≈ 65 articles/s and indexing
800–900 articles/s on feeds_5 and feeds_20. B2 (F8–F10) shows where they bend.

**F4. Re-running is cheap and changes nothing.** Warm runs cost 1.2 s and 4.2 s, download 99.6–99.9 % fewer
bytes, make zero article requests, and leave every count unchanged with a consistent index. Their remaining
cost is entirely discover. Only 25–40 % of feeds answered `304`: the others returned the full feed, which is
downloaded and parsed for nothing new. The 4.2 s of the feeds_20 warm run are the 4 BBC feeds queued on
`feeds.bbci.co.uk` (≈ 1 s each).

**F5. Content losses are visible and explained.** feeds_20 rejected 8 % of new articles:
- **25 robots.txt disallows:** Al Jazeera is the only configured publisher missing from the fetch host table, so it is the likely source. To confirm with the query below.
- **22 thin pages:** under 200 characters extracted, likely JavaScript-rendered pages or video pages. 2 more were saved by the RSS-summary fallback.

Cross-feed URL duplicates are 4.2 %. Document-level duplicates are rare (one canonical match).

```sql
SELECT host, reject_reason, COUNT(*) FROM articles WHERE status = 'rejected' GROUP BY 1, 2 ORDER BY 3 DESC;
```

**F6. On a cold run, "freshness lag" measures the age of the feed backlog, not the pipeline.** Discovery lag
and freshness lag differ by 0.6–3.6 minutes: that is all the pipeline adds. The 24 h median and 28-day p95 on
feeds_20 come from items that were already old when first seen. In steady state, freshness lag ≈ polling
interval + a few minutes, which only periodic warm runs can measure (§9).

```sql
SELECT f.name, COUNT(*) AS n,
       ROUND(AVG((julianday(a.indexed_at) - julianday(a.published_at)) * 24), 1) AS avg_lag_h
FROM articles a JOIN feeds f ON f.id = a.feed_id WHERE a.status = 'indexed'
GROUP BY f.name ORDER BY avg_lag_h DESC;
```

**F7. Two measurement caveats in the run reports:**
- **Discover latency includes the lane wait:** the robots.txt request plus the 1 s politeness delay, and up to 4 s when several feeds share a host. Fetch already records request time only; discover should do the same.
- **Live run reports don't record the CPU count** (B2 reports do: 8 CPUs).

### From B2 (synthetic)

**F8. Extraction is the machine's bottleneck, and it slows down as the corpus grows.** With 4 workers on
8 CPUs, extraction falls from 92 art/s (×1) to 78 (×10) and 62 (×100). Per-page latency rises from 36 → 50 ms
(p50) and 69 → 129 ms (p95), and the ×100 run took 48 % longer than the ×1 rate predicts. Two candidate causes,
to separate in the next iteration:
- **A deduplication lookup that scans the whole table** (verified with `EXPLAIN QUERY PLAN`). The canonical-URL check `WHERE url = ? OR canonical_url = ?` has no usable index (`articles.url` isn't indexed), so it reads every row, once per extracted article whose canonical URL differs from its own. That's quadratic in corpus size. It runs in the main process's event loop, which also hands work to the extraction workers, so every scan delays them. In B2 every copy has a canonical URL different from its own, so the scan runs for every page. Live, it runs only for pages whose canonical differs from the feed URL.
- **The raw layer leaving the page cache:** 3 GB at ×100, against 30 MB at ×1.

Separately, only 4 of the 8 CPUs are used by workers.

**F9. Indexing is fast and nearly flat.** 975–994 art/s up to 37 000 documents, 731 art/s at 541 000. That's a
26 % drop, consistent with FTS5 segment merges growing with the index, on top of one commit per article.
Per-article latency stays at 0.17–0.21 ms (p50), so the cost moves into merge and commit work rather than into
each insert. Indexing remains 11–16× faster than extraction (975 vs 92 art/s at ×1, 994 vs 62 at ×100).

**F10. Search latency grows with the corpus, and FTS5 is fine up to ~10⁵ documents.** p95 is under 3 ms up to
≈ 4 000 documents, 13 ms at 37 000 and 112 ms at 541 000; between the last two points, p50 grows 8× for 14.6× more
documents. FTS5 computes BM25 for **every** matching document before the top-500 cut (DECISIONS §9), so the
cost follows the number of matches. The synthetic corpus multiplies matches exactly ×N (§4.5), so these figures
are a worst case. For a CLI, even 100 ms is fine; for an interactive API with concurrent users, the half-million
mark is where SQLite FTS5 stops being comfortable.

**F11. Storage is linear and predictable.** SQLite holds 11–12.6 KB per indexed article (metadata + text + FTS
index). The raw layer is 56 KB per page (HTML compresses ≈ 6×). The raw layer is therefore ≈ 5× the database:
at ×1000 it would be ≈ 30 GB, against 5.9 GB of database.

**F12. The benchmark itself needs a fix** (§4.5). 172 of 541 seed articles produce duplicate copies, which
shrank the effective ×10 / ×100 corpora to 69–71 %. Extraction figures are unaffected; index / search / size
figures are reported against the effective document count.

---

## 6. Bottleneck model

With `n_h` articles to fetch on host `h`, `d_h = max(min_host_delay_s, Crawl-delay)` and `N` articles:

```
T_fetch   ≈ max_h (n_h × d_h)                    (+ one robots.txt request per host)
            fetch rate ≤ min( Σ_h 1/d_h , max_in_flight / mean_request_time )
T_extract ≈ N / R_extract    R_extract ≈ 92 art/s (small corpus) → 62 art/s (50 k articles), 4 workers on 8 CPUs
T_index   ≈ N / R_index      R_index   ≈ 975–994 art/s (≤ 40 k docs) → 731 art/s (540 k docs)
search    ≈ proportional to matching documents: p95 ≈ 3 ms @ 4 k, 13 ms @ 37 k, 112 ms @ 541 k docs (worst case)
```

| Check (B1) | max_h n_h | Predicted T_fetch | Measured |
|---|---|---|---|
| feeds_5 | 38 (BBC) | ≈ 38 s | 38.2 s |
| feeds_20 | 204 (BBC) | ≈ 204 s | 204.5 s |

---

## 7. Capacity summary

One machine (8 CPUs, 4 extract workers, default settings), in articles per day if the stage ran continuously:

| Stage | Measured rate | Articles / day | Binding constraint |
|---|---|---|---|
| fetch (feeds_20, 11 hosts) | 2.8 art/s observed · ≤ 11 art/s if hosts were balanced | ≈ 240 k observed · ≤ 950 k | politeness × host count, host skew (F2) |
| extract | 92 → 62 art/s (×1 → ×100) | 7.9 M → 5.4 M | CPU workers + main-process dedup scan (F8) |
| index | 975 → 731 art/s (≤ 40 k → 541 k docs) | 84 M → 63 M | SQLite single writer, FTS merges (F9) |
| extract + index | 84 → 41 art/s | 7.3 M → 3.5 M | extract |

**The order of magnitude that matters:** fetch is 1–2 orders of magnitude below the machine stages. On one
machine the pipeline is limited by **politeness and host spread**, then by **extraction CPU**; indexing is never
the first limit in the tested range. How many articles the feeds actually publish per day is still to measure (§9).

---

## 8. Scaling projection

Axes: **number of feeds** and **articles per day**. Per cold run, ≈ 30 entries per feed (feeds_20: 617 / 20).
Rates and sizes come from §4. Two caveats apply to the corpus column:
- **Retention:** the searchable corpus grows with retention (articles/day × days kept), so the search column depends on it.
- **Host spread:** fetch figures assume new feeds bring new hosts, which is optimistic.

| Scale | Feeds | Articles per cold run | Fetch (1 process, polite) | Extract (4 workers) | Index | Search p95 at that size | DB / raw | First to give way |
|---|---|---|---|---|---|---|---|---|
| ×1 | 20 | ≈ 600 | ≈ 3.5 min (host skew) | ≈ 7 s | < 1 s | < 1 ms | 7 MB / 34 MB | — |
| ×10 | 200 | ≈ 6 000 | 3.5–10 min, depending on host spread | ≈ 1.3 min | ≈ 6 s | ≈ 3 ms (measured at 3.9 k) | 75 MB / 0.34 GB | nothing: runs as is |
| ×100 | 2 000 | ≈ 60 000 | lanes fine; `max_in_flight` and one event loop become the cap | ≈ 16 min | ≈ 1 min | ≈ 13 ms (measured at 37 k) | 0.7 GB / 3.4 GB | **extract CPU** + dedup table scan (F8), single writer |
| ×1000 | 20 000 | ≈ 600 000 | several fetch workers, host-partitioned frontier | ≈ 2.7 h | ≈ 14 min | ≈ 112 ms (measured at 541 k) | 6.5 GB / 34 GB | **everything single-node**, and search latency for interactive use |

Design directions, within the MVP's constraints (same stages, same state machine, same idempotent transitions).
To be detailed in the next iteration:

- **×10:** no change. Quick wins worth taking anyway:
  - index `articles.url` (or split the `OR` into two indexed lookups) to remove the F8 scan;
  - batch index commits;
  - record request-only latency for discover.
- **×100:** extraction becomes the limit.
  - Give it all the CPUs (8 workers here), keep deduplication off the event loop, and scale out to several extraction workers.
  - That needs a queue several processes can claim from: Postgres with `SELECT … FOR UPDATE SKIP LOCKED` replaces SQLite for state.
  - The raw layer (≈ 3.4 GB per 60 k articles) moves to object storage.
  - SQLite FTS5 can still serve search (≈ 13–20 ms p95).
- **×1000:**
  - fetch workers partitioned by host (each host owned by one worker, so politeness stays local);
  - an extraction fleet;
  - a message queue between stages;
  - a dedicated search engine (OpenSearch / Tantivy), since FTS5 reaches ≈ 110 ms p95 at half a million documents and grows with matches;
  - an index retention policy (e.g. a hot window of N days);
  - analytics on Parquet with DuckDB.

---

## 9. Next iterations

1. **Fix the B2 perturbation (F12).**
   - Re-run `bench --synthetic x10 --keep` and inspect the duplicates: `SELECT host, canonical_url, COUNT(*) FROM articles WHERE status = 'duplicate' GROUP BY 1, 2 ORDER BY 3 DESC`.
   - Find where the canonical URL hides in those pages (JSON-LD, `itemprop`…), strip it too, and handle text outside `<p>`.
   - Then re-run ×10 / ×100.
2. **Separate the two causes of F8:** add the index on `articles.url`, re-run B2 and compare extraction throughput and per-page latency at ×100.
3. **Use the whole machine:** B2 with `extract_workers = 8`.
4. **Measure the real daily volume and steady-state freshness:** warm runs every hour for 24 h (`ingest` from cron) give the articles/day of feeds_20 and the freshness lag in steady state (F6).
5. **Add a `feeds_50` config** for the third point on the feeds axis.
6. **Identify the robots-blocked publisher** with the F5 query and replace or drop the feed.
7. **Fix the measurement caveats (F7):** request-only latency for discover, and the CPU count in live run reports.
8. **Mitigate host skew (F2):** order the fetch queue round-robin across hosts so short lanes finish early. This doesn't change the total time but improves freshness for small hosts. Alternatively, accept it as the price of politeness and document it.
