# Run `20261204T184021Z-5bab` — config `feeds_5_invalid_host`

Status **completed** · 2026-12-04T18:40:21.345Z → 2026-12-04T18:41:10.125Z (48.78 s) · Python 3.13.18 · SQLite 3.54.1

## Stages

| Stage | Wall (s) | Attempts | Succeeded | Throughput (/s) | Failure rate | p50 (ms) | p95 (ms) | Errors |
|---|---|---|---|---|---|---|---|---|
| discover | 1.17 | 6 | 5 | 4.29 | 0.1667 | 1039.72 | 1141.45 | robots_unavailable: 1 |
| fetch | 44.99 | 151 | 151 | 3.36 | 0.0 | 69.08 | 253.42 | — |
| extract | 2.4 | 151 | 150 | 62.62 | 0.0066 | 50.26 | 113.37 | thin_content: 1 |
| index | 0.2 | 150 | 150 | 755.27 | 0.0 | 0.2 | 0.66 | — |

## Pipeline

| Metric | Value |
|---|---|
| Feeds ok / 304 / failed | 5 / 0 / 1 |
| Feed entries seen / new articles | 151 / 151 |
| URL-level duplicate rate (entry already known) | 0.0 |
| Duplicates by canonical URL / content hash | 0 / 0 |
| Document-level duplicate rate | 0.0 |
| Extracted (page / feed summary) | 150 (150 / 0) |
| Average words per article | 1245.6 |
| Thin pages | 1 |
| Robots blocked / robots unavailable | 0 / 1 |
| Paused hosts (circuit breaker) | — |
| Bytes fetched | 53,640,959 |
| Indexed in run (with publication date) | 150 (150) |
| Freshness lag p50 / p95 (h) | 4.68 / 28.83 |
| Discovery lag p50 / p95 (h) | 4.66 / 28.82 |
| Status totals | discovered: 0, fetched: 0, extracted: 0, indexed: 150, duplicate: 0, rejected: 1, dead: 0 |
| FTS documents = indexed rows | 150 = 150 → ✅ |

## Hosts (fetch)

| Host | OK | p50 (ms) | p95 (ms) | Delay (s) | Paused |
|---|---|---|---|---|---|
| arstechnica.com | 20 | 117.38 | 123.47 | 1.0 | False |
| www.bbc.co.uk | 36 | 13.05 | 20.25 | 1.0 | False |
| www.cnbc.com | 30 | 131.02 | 363.79 | 1.0 | False |
| www.espn.com | 45 | 69.08 | 204.72 | 1.0 | False |
| www.statnews.com | 20 | 58.55 | 87.96 | 1.0 | False |
