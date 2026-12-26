---
redirect_from:
    - /docs/benchmarks
    - /docs/benchmarks/search-benchmark-game
title: Benchmarks
description: SereneDB benchmark results, from the Search Benchmark Game against Lucene and Tantivy to SearchBench's 92 search and analytics queries over 100M and 1B OpenTelemetry logs and VectorBench's vector search over up to 247M Wikipedia embeddings.
sidebar_position: 1
split: headings
---

# Benchmarks

- [Search Benchmark Game](#search-benchmark-game) — SereneDB IResearch vs Lucene vs Tantivy on the industry-standard search retrieval benchmark. SereneDB IResearch wins across every query type and collection mode.
- [SearchBench](https://serenedb.com/searchbench/) — full SereneDB benchmark: 92 search and analytics queries over 100M and 1B OpenTelemetry logs against Elasticsearch, OpenSearch, ArangoDB and the Postgres family. Benchmark source at [github.com/serenedb/searchbench](https://github.com/serenedb/searchbench).
- [VectorBench](#vectorbench) — vector search with and without filters over 10M and 247M Wikipedia embeddings against Qdrant and Elasticsearch, compared at the same recall.

## Search Benchmark Game

The [Search Benchmark Game](https://github.com/quickwit-oss/search-benchmark-game) is a standardized benchmark originally developed by the Tantivy team and maintained by Quickwit. It uses the English Wikipedia corpus with queries derived from the AOL query dataset, and has become the industry yardstick for real-world search performance — adopted by both Tantivy and Lucene.

**IResearch wins across every query type and collection mode.**

[View interactive results →](https://serenedb.com/search-benchmark-game)

### Engines compared

| Engine | Language | Version |
|---|---|---|
| **IResearch** (SereneDB) | C++ | main |
| Lucene | Java | 10.3.0 |
| Tantivy | Rust | 0.25 |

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
- [VectorBench results](https://playground.serenedb.com/vectorbench)
- [Full blog post: The C++ search engine that won the game](https://serenedb.com/blog/search-benchmark-game-overview)
- [IResearch roadmap](https://github.com/serenedb/serenedb/issues/364)
