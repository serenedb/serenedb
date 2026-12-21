---
redirect_from:
    - /docs/benchmarks
    - /docs/benchmarks/search-benchmark-game
title: SereneDB vs Lucene vs Tantivy benchmarks
sidebar_label: Benchmarks
description: Dated SereneDB benchmark results with engine versions and hardware, from median latency per query type against Lucene 10.5 and Tantivy 0.26 to SearchBench's 92 search and analytics queries over 100M and 1B OpenTelemetry logs and VectorBench's vector search over up to 247M Wikipedia embeddings.
sidebar_position: 1
split: headings
---

# SereneDB vs Lucene vs Tantivy benchmarks

- [Search Benchmark Game](#search-benchmark-game) — SereneDB IResearch vs Lucene 10.5 vs Tantivy 0.26 on the industry-standard search retrieval benchmark, run on 2026-09-10. IResearch has the lowest median latency on every query type in every collection mode, tied with Tantivy on one of the 21.
- [SearchBench](#searchbench) — full SereneDB benchmark: 92 search and analytics queries over 100M and 1B OpenTelemetry logs against Elasticsearch, OpenSearch, CrateDB, ArangoDB and the Postgres family. Benchmark source at [github.com/serenedb/searchbench](https://github.com/serenedb/searchbench), interactive results at [serenedb.com/searchbench](https://serenedb.com/searchbench/).
- [VectorBench](#vectorbench) — vector search with and without filters over 10M and 247M Wikipedia embeddings against Qdrant and Elasticsearch, compared at the same recall.

## Search Benchmark Game

The [Search Benchmark Game](https://github.com/quickwit-oss/search-benchmark-game) is a standardized benchmark originally developed by the Tantivy team and maintained by Quickwit. It uses the English Wikipedia corpus with queries derived from the AOL query dataset, and has become the industry yardstick for real-world search performance — adopted by both Tantivy and Lucene.

**IResearch has the lowest median latency on every query type in every collection mode of the 2026-09-10 run; on the single-term COUNT it ties Tantivy at 6 µs** ([raw results](https://github.com/serenedb/search-benchmark-game/blob/master/results.json)).

[View interactive results →](https://serenedb.com/search-benchmark-game)

### Engines compared

| Engine | Language | Version |
|---|---|---|
| **IResearch** (SereneDB) | C++ | 26.09 |
| Lucene | Java | 10.5 |
| Tantivy | Rust | 0.26 |

### Results

Run on 2026-09-10 on an AMD Ryzen 9 9950X with 192 GB RAM and an NVMe SSD, a dedicated bare-metal machine with no other workloads. Each cell is the median, over the queries of that type, of each query's median of 10 runs, in microseconds (µs); lower is better and the lowest in each row is bold. The numbers are computed from the run's [results.json](https://github.com/serenedb/search-benchmark-game/blob/master/results.json).

#### COUNT

| Query type | Queries | IResearch | Lucene | Tantivy |
|---|---|---|---|---|
| Term | 1 | **6** | 8 | **6** |
| Intersection | 300 | **116** | 192 | 134 |
| Union | 301 | **95** | 207 | 184 |
| Phrase | 300 | **228** | 346 | 248 |
| Required/Optional | 40 | **7** | 15 | 34 |
| Negation | 19 | **61** | 228 | 119 |
| Two-phase | 1 | **15,879** | 23,024 | 16,991 |
| All | 962 | **121** | 228 | 172 |

#### TOP 100

| Query type | Queries | IResearch | Lucene | Tantivy |
|---|---|---|---|---|
| Term | 1 | **222** | 2,103 | 878 |
| Intersection | 300 | **144** | 234 | 189 |
| Union | 301 | **199** | 341 | 440 |
| Phrase | 300 | **239** | 367 | 259 |
| Required/Optional | 40 | **549** | 871 | 1,176 |
| Negation | 19 | **89** | 335 | 177 |
| Two-phase | 1 | **15,933** | 25,198 | 17,267 |
| All | 962 | **197** | 323 | 302 |

#### TOP 100 COUNT

| Query type | Queries | IResearch | Lucene | Tantivy |
|---|---|---|---|---|
| Term | 1 | **1,748** | 17,214 | 6,885 |
| Intersection | 300 | **141** | 244 | 192 |
| Union | 301 | **439** | 1,518 | 1,033 |
| Phrase | 300 | **237** | 375 | 260 |
| Required/Optional | 40 | **539** | 876 | 1,198 |
| Negation | 19 | **93** | 338 | 188 |
| Two-phase | 1 | **16,049** | 24,334 | 17,056 |
| All | 962 | **316** | 544 | 434 |

Over all 962 queries IResearch's median is 1.9x lower than Lucene's and 1.4x lower than Tantivy's in COUNT, 1.6x and 1.5x lower in TOP 100, and 1.7x and 1.4x lower in TOP 100 COUNT (computed from the tables above).

### Query types

| Type | Description |
|---|---|
| **Term** | Single high-frequency stop word (`the`). Stress test for raw posting list traversal. |
| **Intersection** | All terms required (`+griffith +observatory`). Tests conjunctive traversal and skipping. |
| **Union** | All terms optional (`griffith observatory`). Most expensive — merges many posting lists. |
| **Phrase** | Consecutive terms in order (`"griffith observatory"`). Requires positional verification. |
| **Required/Optional** | Some terms mandatory, others boost ranking (`+climate policy`). Default Lucene query mode. |
| **Negation** | Required term with exclusions (`+python -snake -monty`). Tests exclusion efficiency. |
| **Two-phase** | Phrase + required term (`+"the who" +uk`). Tests two-phase evaluation. |

### Collection modes

| Mode | Description |
|---|---|
| **COUNT** | Total match count only. No scoring. Isolates raw traversal speed. |
| **TOP 100** | 100 highest-scoring documents by BM25. Tests dynamic pruning (WAND/MaxScore). |
| **TOP 100 COUNT** | Top 100 + exact count. Disables pruning — measures raw scoring throughput. |

### Methodology

- **Corpus**: English Wikipedia (~5 GB), fits entirely in RAM
- **Warmup**: 60 seconds before timing (ensures warm cache, JIT compilation)
- **Execution**: 10 runs per query, shuffled with fixed seed. **Median** latency reported.
- **Mode**: Single-threaded, in-process (no network)
- **Reproducible**: `git clone && make bench`

### Why IResearch is fast

Key architectural decisions behind the results:

- **Block-at-a-time vectorized scoring** — processes documents in cache-friendly blocks instead of one at a time
- **Redesigned top-K collection pipeline** — more efficient candidate management
- **Improved phrase and conjunction queries** — better skipping and position checking

For technical deep-dives, see the blog series:

- [Search optimization 1: Collecting top-K candidates](https://serenedb.com/blog/search-optimization-1)
- [Search optimization 2: Block scoring](https://serenedb.com/blog/search-optimization-2)

### Running the benchmark yourself

```bash
git clone https://github.com/serenedb/search-benchmark-game
cd search-benchmark-game
make bench
```

Results are generated as a static site you can view locally.

## SearchBench

[SearchBench](https://github.com/serenedb/searchbench) runs 92 search and analytics queries over OpenTelemetry logs at 100M and 1B rows: counts, top 100 by BM25, group by, top 100 by time and joins, each crossed with term, phrase, prefix, regexp, wildcard, fuzzy, negation and time-window matching.

**SereneDB finishes all 92 queries at both sizes and has the lowest median latency over them at both: 13.0 ms at 100M and 32.5 ms at 1B** ([SereneDB vs Elasticsearch vs OpenSearch vs CrateDB](https://serenedb.com/blog/searchbench-lucene)).

[View interactive results →](https://serenedb.com/searchbench/)

### Engines compared {#searchbench-engines}

| Engine | Version |
|---|---|
| **SereneDB** | 26.09.1 |
| Elasticsearch | 9.5.0, row index and columnar index mode |
| OpenSearch | 3.8.0 |
| CrateDB | 6.4.1 |

### Results {#searchbench-results}

Published on 2026-09-13 in [SereneDB vs Elasticsearch vs OpenSearch vs CrateDB](https://serenedb.com/blog/searchbench-lucene). Median is the hot median latency over all 92 queries; OpenSearch's is over the 83 it can express, since its query DSL has no joins. Finished counts the queries answered inside the 60-second cap.

| Engine | 100M median | 100M finished | 1B median | 1B finished | 1B on disk |
|---|---|---|---|---|---|
| **SereneDB** | **13.0 ms** | **92 of 92** | **32.5 ms** | **92 of 92** | 112.1 GiB |
| Elasticsearch | 41.7 ms | 92 of 92 | 98.4 ms | 88 of 92 | 153.2 GiB |
| Elasticsearch columnar | 68.1 ms | 92 of 92 | 189.2 ms | 90 of 92 | 112.0 GiB |
| OpenSearch | 47.6 ms | 83 of 83 | 195.2 ms | 83 of 83 | 136.5 GiB |
| CrateDB | 60.1 ms | 87 of 92 | 543.5 ms | 81 of 92 | 190.5 GiB |

Median hot latency per query family, from the same post. `> 60 s` means the family's median query hit the cap, and `n/a` a family the engine has no syntax for.

| Family | Queries | SereneDB 100M | Elasticsearch 100M | OpenSearch 100M | CrateDB 100M | SereneDB 1B | Elasticsearch 1B | OpenSearch 1B | CrateDB 1B |
|---|---|---|---|---|---|---|---|---|---|
| count | 32 | **8 ms** | 15 ms | 40 ms | 29 ms | **19 ms** | 43 ms | 248 ms | 220 ms |
| top 100 by BM25 | 21 | **18 ms** | 19 ms | 23 ms | 52 ms | **33 ms** | 58 ms | 54 ms | 429 ms |
| group by | 14 | **32 ms** | 77 ms | 85 ms | 152 ms | 232 ms | **231 ms** | 887 ms | 1.72 s |
| top 100 by time | 16 | **6 ms** | 48 ms | 51 ms | 20 ms | **12 ms** | 104 ms | 156 ms | 103 ms |
| join | 9 | **198 ms** | 1.59 s | n/a | > 60 s | **1.93 s** | 35.58 s | n/a | > 60 s |

At 1B rows Elasticsearch's group by median is 1 ms lower than SereneDB's, the one family SereneDB does not lead ([SereneDB vs Elasticsearch vs OpenSearch vs CrateDB](https://serenedb.com/blog/searchbench-lucene)).

### Methodology {#searchbench-methodology}

- **Machine**: one GCP `n2-standard-32` (32 vCPUs of Intel Ice Lake at 2.6 GHz, 128 GB RAM) with Ubuntu 24.04.4 LTS on a 3.9 TB `pd-ssd`. One instance of each engine, no clustering and no sharding.
- **Corpus**: OpenTelemetry logs with 15 columns, all stored by every engine; `Body` is the one full-text field and is tokenized the same way everywhere, with no stemming and no stopword removal.
- **Timing**: three runs per query, the best of the last two reported, measured as the client round trip; a query is capped at 60 seconds.
- **Full rules**: each engine's settings, the queries and the commands to run it yourself are in the [SearchBench repository](https://github.com/serenedb/searchbench#readme).

Results against the Postgres family are in [SereneDB vs ParadeDB vs TigerData vs Postgres](https://serenedb.com/blog/searchbench-postgres), and against ArangoDB in [SereneDB vs ArangoDB on search performance](https://serenedb.com/blog/searchbench-arangodb).

## VectorBench

[VectorBench](https://github.com/serenedb/vectorbench) measures vector search in databases the way ClickBench measures analytics: every engine runs the same queries on the same data and machine, tunes in the open and publishes everything it measured. Each engine trades recall for speed along its own curve, so every engine publishes that curve for every group of queries, and the results table reads each engine's speed off its curve at the recall a row asks for.

[View interactive results →](https://playground.serenedb.com/vectorbench)

### Engines compared

| Engine | Version | Index |
|---|---|---|
| **SereneDB** | 26.11.1 | HNSW |
| Qdrant | 1.20.0 | HNSW |
| Elasticsearch | 9.5.6 | Lucene HNSW |

All three build their graphs with the same settings: `m` = 16 and `ef_construction` = 256.

### Data and queries

- **Corpus**: Cohere `wikipedia-2023-11-embed-multilingual-v3`, 1024 dimensions, inner product, in 323 languages. Two sizes: the first 10M vectors, and the whole corpus of 247M.
- **Queries**: 10,000 queries held out from the corpus, the same at both sizes, each asking for the top 10, 100 or 1,000 neighbours.
- **Filters**: queries run without a filter and with these filters:
  - equality on a column, keeping 10%, 1% or 0.1% of the rows
  - a range on a number, keeping 10% or 1%
  - equality and a range together, keeping 1%
  - the query's own cluster of vectors, or a cluster far from it
  - the query's own language, or another language
- **Recall**: unfiltered rows at recall 0.90, 0.95 and 0.99, filtered rows at 0.95 and the two hardest also at 0.99, plus exact search. Recall is measured against the exact top 1,000 for each filter.

### Methodology

- **Machine**: AWS c7i.24xlarge (96 vCPU, 185 GB RAM), data on EBS. One engine runs at a time.
- **10M**: vectors, graphs and quantized codes all fit in RAM. Every engine uses 8-bit codes and no reranking, so the 0.99 rows are out of reach for all of them.
- **247M**: the codes and graphs stay in RAM and the 1 TB of float vectors stays on disk, so every rescore reads them from EBS. The page cache is emptied before each group of queries.
- **Views**: throughput with 32 clients and latency with one client.
- **Tuning**: each engine declares its search settings in the open and runs each one as a separate point on its curve.

The full rules are in the [methodology](https://github.com/serenedb/vectorbench/blob/main/docs/methodology.md), and the [README](https://github.com/serenedb/vectorbench#readme) has each engine's settings and the commands to run the benchmark yourself.

## See also

- [Interactive benchmark results](https://serenedb.com/search-benchmark-game)
- [SearchBench results](https://serenedb.com/searchbench/)
- [VectorBench results](https://playground.serenedb.com/vectorbench)
- [Full blog post: The C++ search engine that won the game](https://serenedb.com/blog/search-benchmark-game-overview)
- [IResearch roadmap](https://github.com/serenedb/serenedb/issues/364)
