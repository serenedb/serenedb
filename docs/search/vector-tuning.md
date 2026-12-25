---
redirect_from:
    - /docs/sql/indexes/inverted/vector-tuning
title: "Tune vector search: HNSW vs IVF, recall"
sidebar_label: Tune Vector Search
description: "Choose HNSW or IVF, raise recall with ef_search or nprobe and shrink the index with scalar, product or binary quantization, with measured sizes and recall."
sidebar_position: 8
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Tune vector search: HNSW vs IVF, recall

A [vector index](./vector-search.md) answers a nearest-neighbor query fast because it compares the query with a small part of the stored vectors. It returns most of the true nearest rows and can miss a few: the share it returns is its **recall**. This page helps you choose between `hnsw` and `ivf`, measure recall on your own data, and trade recall against speed and index size.

## The test data {#test-data}

The numbers on this page come from two sets of embeddings, searched with the cosine distance:

| Set | Rows | Dimensions | Queries |
|---|---|---|---|
| Sentences of the SQuAD dataset, embedded with `all-minilm` | 104,236 | 384 | 1,000 SQuAD questions |
| Passages of Simple English Wikipedia, embedded with Cohere `embed-multilingual-v3.0` | 100,000 | 1,024 | 1,000 other passages of the same set |

Each query asks for the 10 nearest rows. Recall@10 is the share of the true 10 nearest rows that a query returns, averaged over the queries. Times are medians of single queries on one machine: use them to compare the rows of a table with each other.

## HNSW or IVF {#hnsw-or-ivf}

`hnsw` links the vectors into a graph, and `ivf` groups them into clusters. With their default options, on the test data:

| | `hnsw` | `ivf` |
|---|---|---|
| Recall@10 | 0.999 and 0.997 | 0.912 and 0.939 |
| Time per query | 0.78 and 1.10 ms | 0.70 and 1.41 ms |
| Time per query at a recall@10 of 0.98 or more | 0.44 and 0.89 ms | 1.25 and 2.79 ms |
| `CREATE INDEX` on the loaded table | 4.2 and 6.1 s | 1.1 and 2.2 s |
| Index size | 51 and 117 MB | 41 and 103 MB |
| Server memory added by 500 queries | 168 MB | 40 MB |

Each cell gives the 384-dimension set first and the 1,024-dimension set second; the memory row is for the 1,024-dimension set. The table itself, which keeps the full vectors, took 141 and 193 MB.

Choose `hnsw` for high recall at low latency: at the same recall it answered about three times faster. Choose `ivf` when the build time or the server's memory matters more: it built up to four times faster and held a quarter of the memory. The recall of either index goes up with one session setting, shown below.

pgvector's `ivfflat` index corresponds to `ivf` with `quant = 'none'`, and its `hnsw` index to `hnsw` with `quant = 'none'`.

For the two indexes on one million Cohere vectors, from a plain top-10 query to a 1% filter, with the SQL to reproduce it, see [HNSW vs IVF: recall, speed and memory measured in one engine](https://serenedb.com/blog/hnsw-vs-ivf).

## Measure recall on your data {#measure-recall}

Recall depends on the data, so measure it with a sample of your own queries. The examples on this page use a table of 5,000 items with an 8-dimension embedding:

<SqlLogicTest id="search/vector-tuning/items" />

Run each query twice: through the index, and with [`sdb_ann_force_exact`](./visibility-and-maintenance.md#session-settings), which returns the exact nearest rows. The share of rows that both runs return is the recall:

<SqlLogicTest id="search/vector-tuning/recall" />

To measure many queries and compare settings, follow [Check the vector index's recall against exact search](./recipes/ranking/rag-evaluation.md#check-the-vector-indexs-recall-against-exact-search).

## Raise the recall of an HNSW index {#hnsw-ef-search}

[`sdb_hnsw_ef_search`](./visibility-and-maintenance.md#session-settings) sets how many candidates an `hnsw` query considers. A larger value finds more of the true nearest rows and takes longer. The default `-1` uses the index's `ef_construction`, 200 unless the index sets another value, or the query's `LIMIT` when that is larger.

| `sdb_hnsw_ef_search` | Recall@10, 384 dimensions | Time | Recall@10, 1,024 dimensions | Time |
|---|---|---|---|---|
| 20 | 0.968 | 0.41 ms | 0.889 | 0.65 ms |
| 30 | 0.982 | 0.44 ms | 0.938 | 0.69 ms |
| 50 | 0.992 | 0.49 ms | 0.970 | 0.75 ms |
| 100 | 0.999 | 0.58 ms | 0.992 | 0.89 ms |
| 200, the default | 1.000 | 0.76 ms | 0.997 | 1.10 ms |

A query with a larger `LIMIT` gains from a larger value: at `LIMIT 100` the default returned 0.994 and 0.982 of the 100 nearest rows.

Set it for a session, or for one transaction with `SET LOCAL`:

<SqlLogicTest id="search/vector-tuning/ef_search" />

Two options of the index change recall too, and a change of either builds the index again:

- `ef_construction` sets how many candidates the build considers for each vector. At the same `sdb_hnsw_ef_search` of 100, an index built with 400 found as many of the nearest rows as one built with the default 200, and its `CREATE INDEX` took 1.7 to 1.9 times as long. One built with 100 took 40% to 45% less time and lost up to 0.011 of recall.
- `m` sets how many neighbors each vector links to. At an `sdb_hnsw_ef_search` of 50, lowering it from the default 32 to 16 lost 0.009 to 0.013 of recall, and raising it to 64 gained 0.003. The index size changed by less than 6%.

Raise `sdb_hnsw_ef_search` first: it needs no new build.

## Raise the recall of an IVF index {#ivf-nprobe}

[`sdb_ivf_search_nprobe`](./visibility-and-maintenance.md#session-settings) sets how many clusters an `ivf` query reads in each segment of the index. More clusters find more of the true nearest rows and take longer. The default `-1` picks the number from the query's `LIMIT` and the size of the segment.

| `sdb_ivf_search_nprobe` | Recall@10, 384 dimensions | Time | Recall@10, 1,024 dimensions | Time |
|---|---|---|---|---|
| 8 | 0.865 | 0.61 ms | 0.920 | 1.08 ms |
| `-1`, the default | 0.912 | 0.70 ms | 0.939 | 1.41 ms |
| 16 | 0.937 | 0.82 ms | 0.959 | 1.69 ms |
| 32 | 0.981 | 1.25 ms | 0.986 | 2.79 ms |
| 64 | 0.996 | 2.54 ms | 0.996 | 5.24 ms |

The default keeps recall about the same for a larger `LIMIT`: at `LIMIT 100` it returned 0.939 and 0.961 of the 100 nearest rows. The setting is set the same way as `sdb_hnsw_ef_search`, for a session or with `SET LOCAL`.

An `ivf` query that reads many clusters of a segment can spread that segment over several cores, each taking a range of its row groups ([`row_group_size`](../reference/sql/statements/create-index.md#index-options)). This helps on tables with a few large segments when you raise `sdb_ivf_search_nprobe`. When several such top-k searches run at once, new searches can use fewer workers to share the available cores.

A query that reads few clusters keeps each segment on one core, and so does every `hnsw` query. An exact search ([`sdb_ann_force_exact`](./visibility-and-maintenance.md#session-settings)) spreads each segment over its row groups.

## Shrink the index with quantization {#quantization}

By default an index stores each vector as 8-bit codes (`sq8`) and reads the full vectors of its best candidates to put them in exact order. The `quant` option of the index chooses another code; [Quantization](./vector-search.md#quantization) describes each one. Sizes and recall of `hnsw` indexes on the test data, with the default options otherwise:

| `quant` | Size, 384 dimensions | Recall@10 | Size, 1,024 dimensions | Recall@10 |
|---|---|---|---|---|
| `none` | 170 MB | 0.999 | 422 MB | 0.997 |
| `fp16` | 89 MB | 0.999 | 212 MB | 0.997 |
| `sq8`, the default | 51 MB | 0.999 | 117 MB | 0.997 |
| `osq` with `nb_bits = 4` | 31 MB | 0.999 | 60 MB | 0.998 |
| `sq4` | 29 MB | 0.999 | 59 MB | 0.998 |
| `tq` | 25 MB | 0.999 | 46 MB | 0.997 |
| `bq` with `nb_bits = 2` | 21 MB | 0.921 | 35 MB | 0.880 |
| `pq` | 20 MB | 0.974 | 34 MB | 0.985 |
| `rabitq` | 21 MB | 0.998 | 25 MB | 0.996 |
| `bq` | 17 MB | 0.838 | 23 MB | 0.770 |
| `osq` | 16 MB | 0.995 | 22 MB | 0.956 |

- `sq4`, `tq` and `osq` with `nb_bits = 4` took 40% to 60% of the default size and kept its recall.
- `rabitq` reached the same recall at a quarter of the default size at 1,024 dimensions, and its `CREATE INDEX` took seven to eight times as long. It was measured with `metric = 'ip'`, which orders these unit-length vectors as the cosine distance does.
- `bq` and `osq` give the smallest indexes. Their recall depends most on re-scoring, below.

### Re-scoring {#rescoring}

A code gives an estimate of the distance. [`sdb_ann_rescore_width`](./visibility-and-maintenance.md#session-settings) sets how many candidates have their full vectors read to get the exact distance before the final rows are chosen. The default `-1` uses a width chosen for each quantizer. A larger width recovers the recall of a coarse code:

| `quant` | Recall@10 at the default width, 384 / 1,024 dimensions | At `sdb_ann_rescore_width = 10` |
|---|---|---|
| `bq` | 0.838 / 0.771 | 0.983 / 0.979 |
| `bq` with `nb_bits = 2` | 0.921 / 0.880 | 0.996 / 0.994 |
| `osq` | 0.995 / 0.956 | 0.998 / 0.995 |

With a width of 10 these queries took up to twice as long. A larger `sdb_hnsw_ef_search` alone did not help `bq`: at 400 its recall stayed at 0.839 and 0.767.

On an `ivf` index, re-scoring reads candidates from every cluster the query reads. A width of 10 raised the recall of `bq` and `pq` there, and made queries on `rabitq` and `osq` 20 to 40 times slower without finding more rows. For those two, raise `sdb_ivf_search_nprobe` instead.

### Compare two codes on your data {#compare-codes}

An index can be read by its name after `FROM`, so two indexes on one column can be compared on the same queries:

<SqlLogicTest id="search/vector-tuning/second_index" />

Measure the recall through each index as [above](#measure-recall), then drop the one you don't keep: every write to the table updates both.

## Keep the query shape the index serves {#query-shape}

The index answers `ORDER BY <distance> LIMIT k`, with the distance operator that matches the index's metric. `EXPLAIN` shows it as one `IRESEARCH_SCAN` with a `Score:` and a `Top:`:

<SqlLogicTest id="search/vector-tuning/plan" />

A second sort key computes the distance of every stored vector, and so does a sort by an expression of the distance, such as `round(distance, 3)`. To show a rounded distance, round it in the select list and sort by the operator. To order rows at the same distance by `id`, sort them in an outer query:

<SqlLogicTest id="search/vector-tuning/ties" />

A query vector that comes from a subquery computes the distance of every row too. To find the rows nearest to a stored row, read its vector first and pass it to the query as a parameter. In SQL alone, keep the vector in a setting:

<SqlLogicTest id="search/vector-tuning/near_row" />

## See also

- [Vector Search](./vector-search.md): the index options, the distance operators and filtered search
- [RAG Evaluation](./recipes/ranking/rag-evaluation.md): score retrieval with recall@k, MRR and nDCG
- [HNSW vs IVF: recall, speed and memory measured in one engine](https://serenedb.com/blog/hnsw-vs-ivf): both indexes measured on one million vectors
- [Inverted index maintenance](./visibility-and-maintenance.md#session-settings): every session setting of the index
