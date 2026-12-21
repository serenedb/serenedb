---
title: "Vector Quantization: Shrink a Vector Index and Keep Recall"
sidebar_label: "Vector Quantization"
description: "Scalar, product, binary and RaBitQ quantization of a SereneDB vector index: what each quant code stores, its measured size and recall@10, and re-scoring."
sidebar_position: 7.5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Vector Quantization: Shrink a Vector Index and Keep Recall

Vector quantization stores each embedding of a [vector index](./vector-search.md) as a short code instead of 32-bit floats, so the index takes less disk and memory and compares vectors faster. In SereneDB the `quant` option of an `hnsw` or `ivf` index picks the code, from 16-bit floats down to one bit per dimension, and the default `sq8` keeps one byte per dimension. A code only estimates the distance, so SereneDB reads the full vectors of the best candidates again, which is called re-scoring, and that keeps the recall of most codes close to an unquantized index.

In machine learning the same name also covers codebook models such as VQ-VAE; this page is about compressing the vectors a search index stores.

## What quantization does to a vector index {#what-it-does}

A quantized index keeps two copies of each embedding: the code, which the search reads for every candidate it visits, and the full vector in the table, which only the final candidates need. For a `FLOAT[1024]` column the code of one row is 4,096 bytes unquantized, 1,024 bytes with `sq8` and 128 bytes with a 1-bit code. The smaller the code, the more candidates fit in memory and the faster each comparison runs, and the coarser the estimate of the distance before re-scoring.

Quantization works with the `l2`, `ip` and `cosine` metrics. An index with `metric = 'l1'` keeps full-precision vectors and accepts `quant = 'none'` only.

## The quantization codes SereneDB has {#codes}

Set the code with `quant` in the index's options. Bits per dimension are for the code alone; `none` is the 32-bit float vector.

| `quant` | Bits per dimension | How it encodes a vector | Pick it for |
|---|---|---|---|
| `none` | 32 | Full floats, never re-scored | Exact distances inside the index, and every `l1` index |
| `fp16`, `bf16` | 16 | Half-precision or bfloat16 floats; answered from the codes without re-scoring | Half the size with distances nearly exact |
| `sq8` (default) | 8 | Scalar quantization: each dimension mapped to 256 levels between that dimension's minimum and maximum | The default balance of size and recall |
| `usq8` | 8 | Like `sq8`, with one minimum and maximum for the whole vector | Faster decoding than `sq8` |
| `sq4`, `usq4` | 4 | Scalar quantization to 16 levels | Half the size of `sq8` |
| `tq` | `nb_bits`: 1 to 5, or 1.5 (default 3) | Low-bit quantization at the chosen width | A size between `sq4` and the 1-bit codes |
| `osq` | `nb_bits`: 1, 2, 4, 7 or 8 (default 1), plus 16 bytes per vector | Codes relative to the centroid, on an interval fitted to each vector | Small indexes whose scores estimate the real distance |
| `pq` | 2 with the default `pq_m` | Product quantization: the vector split into `pq_m` subvectors, each replaced by the nearest entry of its own codebook | High compression on wide vectors |
| `rabitq` | 1 plus extra magnitude bits (default 1 in all) | RaBitQ: one sign bit per dimension, with optional extra bits | The smallest indexes that kept the default's recall on wide embeddings |
| `bq` | `nb_bits`: 1, 1.5 or 2 (default 1) | Binary quantization: one bit per dimension against a cut point fitted to that dimension | The smallest codes and the cheapest comparisons |

`CREATE INDEX` rejects a `quant` value outside this list and lists the accepted ones in its error.

## Measured size and recall per code {#measured}

On real embeddings, `sq4`, `tq`, `osq` with `nb_bits = 4` and `rabitq` kept the recall@10 of the default `sq8` at about 20% to 60% of its size. The numbers come from the two sets of embeddings on [Tune Vector Search](./vector-tuning.md#test-data): 104,236 SQuAD sentences at 384 dimensions and 100,000 Simple English Wikipedia passages at 1,024 dimensions, each searched with 1,000 queries for the 10 nearest rows by cosine distance, through `hnsw` indexes with their default options otherwise:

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

- `sq4`, `tq` and `osq` with `nb_bits = 4` took 40% to 60% of the default size at the same recall.
- `rabitq` took a quarter of the default size at 1,024 dimensions with the same recall, and its `CREATE INDEX` took seven to eight times as long. It was built with `metric = 'ip'`, which ranks these unit-length vectors in the same order as the cosine distance.
- `bq` and 1-bit `osq` built the smallest indexes; their recall depends most on [re-scoring](#rescoring).

The same comparison on 20,000 generated 64-dimension vectors in 50 clusters, with 100 queries, on SereneDB 26.12.1 (the script is under [Measure recall on many queries](#many-queries)). An `hnsw` build is not identical from one run to the next, so each cell gives the range over three builds:

| `quant` | Recall@10 | At `sdb_hnsw_ef_search = 400` |
|---|---|---|
| `none`, `sq8`, `sq4`, `osq` with `nb_bits = 4`, `rabitq` with `nb_bits = 4` | 1.000 | |
| `pq` | 0.998 to 1.000 | |
| `fp16`, `tq` | 0.999 | |
| `rabitq` | 0.915 | 1.000 |
| `bq` with `nb_bits = 2` | 0.906 to 0.913 | |
| `osq` | 0.873 to 0.879 | 1.000 |
| `bq` | 0.810 to 0.813 | 1.000 |

On these narrow vectors the 1-bit codes found 81% to 92% of the nearest rows at the default search width, and all of them with a wider [graph search](./vector-tuning.md#hnsw-ef-search). Measure on your own embeddings before you pick a code: the result depends on the data.

## Re-scoring {#rescoring}

Re-scoring reads the full vectors of the best candidates and orders them by the exact distance, so a code's estimate decides which rows are candidates, not their final order. [`sdb_ann_rescore_width`](./visibility-and-maintenance.md#session-settings) sets how many candidates are re-scored. The default `-1` picks a width for each code, `0` answers from the codes alone, and a larger number re-scores more candidates.

On the real embeddings above, a width of 10 raised the recall@10 of the binary codes of an `hnsw` index:

| `quant` | Recall@10 at the default width, 384 / 1,024 dimensions | At `sdb_ann_rescore_width = 10` |
|---|---|---|
| `bq` | 0.838 / 0.771 | 0.983 / 0.979 |
| `bq` with `nb_bits = 2` | 0.921 / 0.880 | 0.996 / 0.994 |
| `osq` | 0.995 / 0.956 | 0.998 / 0.995 |

- With a width of 10 those queries took up to twice as long.
- On that data a wider graph search alone did not help `bq`: at an `sdb_hnsw_ef_search` of 400 its recall stayed at 0.839 and 0.767. On the generated 64-dimension vectors it was the other way round: a width of 10 did not raise the recall of `bq`, `osq` or `rabitq`, and an `sdb_hnsw_ef_search` of 400 found every nearest row. Try both settings on your data.
- On an `ivf` index, re-scoring reads candidates from every cluster the query reads. A width of 10 raised the recall of `bq` and `pq` there, and made queries on `rabitq` and `osq` 20 to 40 times slower without finding more rows: for those two, raise [`sdb_ivf_search_nprobe`](./vector-tuning.md#ivf-nprobe) instead.

## Choosing a quantization code {#choosing}

1. Keep `sq8`, the default, unless the index size or memory matters: it kept the recall of unquantized vectors on every data set above.
2. For a smaller index at the same recall, try `sq4`, `tq` or `osq` with `nb_bits = 4`: 40% to 60% of the default size on the real embeddings.
3. For wide embeddings (hundreds of dimensions and more), try `rabitq`: a quarter of the default size at 1,024 dimensions with the same recall, at a slower build.
4. For the smallest codes, use `bq` or 1-bit `osq`, and raise `sdb_ann_rescore_width` or `sdb_hnsw_ef_search` until the recall is where you need it.
5. For half the size with no re-scoring at all, use `fp16`, or `bf16` for values beyond ±65504.
6. Compare the candidates on your own queries, as below, and keep the one that meets your recall at the smallest size.

## The options of each code {#options}

Codes with a width take it as an option next to `quant`. Build a second index on the same column to compare it with the first:

<SqlLogicTest id="search/vector-quantization/passages" />

<SqlLogicTest id="search/vector-quantization/codes" />

### Product quantization: `pq_m` {#pq}

`pq_m` sets how many subvectors `pq` splits a vector into, and it must divide the vector's dimension. Each subvector takes one byte on an `hnsw` index and 4 bits on an `ivf` index. The default is about one subvector per 4 dimensions on `hnsw` and one per 2 on `ivf`, which is 2 bits per dimension either way. A larger `pq_m` keeps more of each vector.

<SqlLogicTest id="search/vector-quantization/pq_m" />

### RaBitQ: `nb_bits` and `rabitq_bits` {#rabitq}

RaBitQ stores one sign bit per dimension, and the bit count adds magnitude bits, from `1` (signs only, the default) to `9`. An `hnsw` index takes it as `nb_bits`; an `ivf` index takes `rabitq_bits`, or `nb_bits`. On an `ivf` index `rabitq` works with the `l2` and `ip` metrics; for cosine distance on unit-length vectors, `ip` gives the same order:

<SqlLogicTest id="search/vector-quantization/ivf_rabitq" />

### Binary quantization: `nb_bits` and `query_bits` {#bq}

`bq` stores 1 bit per dimension by default. `nb_bits = 2` adds a second bit, which splits each dimension into a low, a middle and a high range, and `1.5` shares that second bit between two neighboring dimensions. `query_bits` sets how the query is encoded: `1`, the default, compares bit counts and is the fastest; `4` and `8` keep the query as 4- or 8-bit integers for a closer estimate of the distance.

`osq` takes `query_bits` too: `4` (the default) or `8` when `nb_bits` is at most 4. `tq` takes only `nb_bits`.

## Measure recall on your data {#measure-recall}

Recall is the share of the true nearest rows that the index returns. Read the true nearest rows with [`sdb_ann_force_exact`](./visibility-and-maintenance.md#session-settings) on, which scores every stored vector, and keep them in a table. The query vector is kept in a setting, so each query below reads it as a constant and runs through its index:

<SqlLogicTest id="search/vector-quantization/nearest" />

Then name each index after `FROM` and count how many of the exact rows it returns:

<SqlLogicTest id="search/vector-quantization/recall" />

With `sdb_ann_rescore_width = 0` the same indexes answer from their codes alone, and miss some of the nearest rows that re-scoring found; how many depends on the build of the index, so this check only shows that rows were missed:

<SqlLogicTest id="search/vector-quantization/rescore_zero" />

Drop the indexes you don't keep: every write to the table updates all of them.

### Measure recall on many queries {#many-queries}

One query is a spot check. For a number to decide by, run a few hundred queries through each index. The script below runs in `psql`, where `\gexec` executes each row of a result as a statement, and produced the table of generated vectors above:

<details>
<summary>The script</summary>

```sql
CREATE TABLE docs (id INTEGER PRIMARY KEY, emb FLOAT[64]);

INSERT INTO docs
SELECT i, list_transform(range(64), lambda j: (hash((i % 50) * 64 + j + 1000000) % 2000) / 1000.0 - 1.0 + ((hash(i * 64 + j) % 2000) / 1000.0 - 1.0) * 0.5)::FLOAT[64]
FROM range(1, 20001) t(i);

CREATE TABLE codes (code VARCHAR, opts VARCHAR);

INSERT INTO codes VALUES
    ('none', 'none'), ('fp16', 'fp16'), ('sq8', 'sq8'), ('sq4', 'sq4'), ('tq', 'tq'),
    ('osq4', 'osq'', nb_bits = ''4'), ('osq', 'osq'), ('pq', 'pq'),
    ('rabitq', 'rabitq'), ('rabitq4', 'rabitq'', nb_bits = ''4'),
    ('bq2', 'bq'', nb_bits = ''2'), ('bq', 'bq');

SELECT format('CREATE INDEX docs_%s ON docs USING inverted (id, emb hnsw (metric = ''l2'', quant = ''%s''))', code, opts)
FROM codes \gexec

CREATE TABLE qs AS
SELECT q AS qid, list_transform(range(64), lambda j: (hash((q % 50) * 64 + j + 1000000) % 2000) / 1000.0 - 1.0 + ((hash(5000000 + q * 64 + j) % 2000) / 1000.0 - 1.0) * 0.5)::FLOAT[64] AS emb
FROM range(1, 101) t(q);

CREATE TABLE runs (code VARCHAR, qid INTEGER, id INTEGER);

SET sdb_ann_force_exact = true;
SELECT format('INSERT INTO runs SELECT %L, %s, id FROM docs ORDER BY emb <-> %L::FLOAT[64] LIMIT 10', 'exact', qid, emb)
FROM qs \gexec
RESET sdb_ann_force_exact;

SELECT format('INSERT INTO runs SELECT %L, %s, id FROM docs_%s ORDER BY emb <-> %L::FLOAT[64] LIMIT 10', code, qid, code, emb)
FROM codes, qs \gexec

SELECT r.code,
       COUNT(DISTINCT r.qid) AS queries,
       (COUNT(e.id)::DOUBLE / COUNT(*))::DECIMAL(4, 3) AS recall_at_10
FROM runs r
LEFT JOIN runs e ON e.code = 'exact' AND e.qid = r.qid AND e.id = r.id
WHERE r.code <> 'exact'
GROUP BY r.code
ORDER BY recall_at_10, r.code;
```

</details>

To measure a setting, run the `INSERT` line again between `SET sdb_hnsw_ef_search = 400;` and `RESET sdb_hnsw_ef_search;`, with another label than `code` in its first column. [RAG Evaluation](./recipes/ranking/rag-evaluation.md#check-the-vector-indexs-recall-against-exact-search) uses the same method for one index and several settings.

## See also

- [Vector Search](./vector-search.md#quantization): the index options, the distance operators and the defaults of re-scoring for each code
- [Tune Vector Search](./vector-tuning.md): HNSW or IVF, and the settings that raise recall
- [HNSW vs IVF: recall, speed and memory measured in one engine](https://serenedb.com/blog/hnsw-vs-ivf): both index kinds measured on one million vectors
- [Inverted index maintenance](./visibility-and-maintenance.md#session-settings): every session setting of the index
