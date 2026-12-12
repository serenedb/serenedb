---
redirect_from:
    - /docs/quick-start
title: "Quick start: install SereneDB and run full-text and vector search"
sidebar_label: Quick start
description: "Install SereneDB with Docker or one shell command, connect with psql, load a Hugging Face dataset and search it with SQL. Full-text search works without an embedding model."
sidebar_position: 1
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

SereneDB is a search-OLAP database: one engine that runs full-text search, vector (semantic) search and analytical queries over the same data. It speaks the PostgreSQL wire protocol and SQL, so your existing clients and drivers work with it. It ships as a single binary with nothing else to run.

## Install

<Tabs>
<TabItem value="docker" label="DOCKER" default>

```sh
curl https://install.serenedb.com | sh
```

Or run the image directly:

```sh
docker run -d --name serenedb -p 7890:7890 -e SERENEDB_HOST_AUTH_METHOD=trust serenedb/serenedb
```

</TabItem>
<TabItem value="linux" label="LINUX">

```sh
curl https://linux.serenedb.com | sh
```

Then start the server. It keeps its data in a `serenedb-data` folder in the current directory, and `chmod 700` lets only your user open it:

```sh
mkdir -p serenedb-data && chmod 700 serenedb-data
serened
```

Direct downloads are available on the [GitHub releases page](https://github.com/serenedb/serenedb/releases). [Installation](../installation/index.md) covers the other ways to install.

</TabItem>
</Tabs>

## Connect

SereneDB speaks the PostgreSQL wire protocol. Connect with `psql` or any PostgreSQL-compatible client:

```sh
psql -h localhost -p 7890 -U postgres
```

No credentials are required by default.

## AI search in 60 seconds

Everything from here runs in that one session. You load a real dataset, add embeddings and index it. Then you run lexical, semantic and analytical queries over the same data, with no second system and no copies of the data.

Embeddings come from an embedding model behind an API, such as OpenAI's. Without one, skip [Generate embeddings](#generate-embeddings), choose **Full-text only** when you [create the index](#index-for-full-text-and-vector-search), and skip [hybrid search](#hybrid-search-lexical-and-semantic). Full-text search and analytics work the same.

### Load data from Hugging Face

SereneDB reads Parquet, CSV and JSON directly from [object storage](../data/object-storage/index.md), HTTP and the Hugging Face Hub, with no import job and no schema to define up front. A `CREATE TABLE ... AS` over a remote dataset makes an ordinary table of it:

<SqlLogicTest id="get-started/quick-start/example_001" hideResult />

That is a real public dataset of films, read over the network in one statement. You can also skip loading and index files **in place** on S3 or disk: see [zero-ETL search over external data](../sql/indexes/inverted/external-data.md).

The results on this page come from a smaller table of 12 films, so the numbers you get from the full dataset differ. To get the same results, or to work without network access, create that table instead of loading the dataset:

<details>
<summary>12 films</summary>

<SqlLogicTest id="get-started/quick-start/sample_data" hideResult />

</details>

### Ask an analytical question

`movies` behaves like any SQL table. Aggregate it the way you would in any analytical database:

<SqlLogicTest id="get-started/quick-start/example_002" />

### Generate embeddings

To search by *meaning* as well as by keywords, turn each overview into an embedding vector. [`ai_embed`](../sql/functions/ai.md#ai_embed) calls an embedding model from SQL and returns a vector you store in a fixed-size `FLOAT[N]` column, with no pipeline and no separate vector service.

`ai_embed` reaches the model through a secret, which [`CREATE SECRET`](../sql/statements/create_secret/index.md) makes. For OpenAI, the secret needs only your API key:

<SqlLogicTest id="get-started/quick-start/openai_secret" hideResult />

Then add a column for the vectors and fill it. `text-embedding-3-small` returns 1536 numbers for each text:

<SqlLogicTest id="get-started/quick-start/example_003" hideResult />

Any OpenAI-compatible endpoint works, including a local [Ollama](https://ollama.com/) server: see [Providers](../sql/functions/ai.md#providers).

### Index for full-text and vector search

A single [inverted index](../sql/indexes/inverted/index.md) covers both kinds of search: a [text analyzer](../sql/indexes/inverted/text-analysis.md) over the text columns and an `ivf` index over the embedding. The index is stored with the table, beside its [columnar data](../sql/indexes/inverted/columnstore.md), so `movies` keeps serving analytical queries. Without embeddings, index the text columns only:

<Tabs>
<TabItem value="vector" label="Full-text and vector" default>

<SqlLogicTest id="get-started/quick-start/example_004" hideResult />

</TabItem>
<TabItem value="text" label="Full-text only">

<SqlLogicTest id="get-started/quick-start/index_text_only" hideResult />

</TabItem>
</Tabs>

### Full-text search

Query the index by name, match text with the [`@@` operator](../sql/indexes/inverted/full-text-search.md) and a query constructor like `ts_phrase`, then [rank by `BM25`](../sql/indexes/inverted/ranking.md):

<SqlLogicTest id="get-started/quick-start/example_005" />

### Hybrid search: lexical and semantic

Hybrid search needs the embeddings. A full-text predicate narrows the rows to those that *mention* a term, and the `<=>` distance to a query embedding ranks them by what they *mean*, in one statement against one index. Embed the query text at search time with the same `ai_embed`:

<SqlLogicTest id="get-started/quick-start/example_006" />

Of the four films whose overview mentions "space", the three closest to the query embedding come back. In the result above, the one left out is WALL-E, an animated film for children that is set in space. Which three depends on the embedding model.

To try vector search without an embedding endpoint, run [demo4](https://github.com/serenedb/serenedb/tree/main/examples/demo4): its dataset comes with embeddings.

### Search and analytics, one query {#search-and-analytics-one-query}

The same index serves aggregations. The search predicate selects the rows, and the `GROUP BY` runs over them in a single statement:

<SqlLogicTest id="get-started/quick-start/example_007" />

<DocCallout type="bestPractice" title="One engine, one query">
Full-text recall, semantic ranking and a `GROUP BY` run over the same data in one engine. There is no search cluster to keep in sync, no vector store to load and no warehouse to copy into.
</DocCallout>

## Demos

The [examples](https://github.com/serenedb/serenedb/tree/main/examples) folder of the SereneDB repository has demos that run against real data:

- [demo0](https://github.com/serenedb/serenedb/tree/main/examples/demo0): full-text search over Parquet files on Hugging Face, without loading them.
- [demo1](https://github.com/serenedb/serenedb/tree/main/examples/demo1): the same search over local Parquet files.
- [demo2](https://github.com/serenedb/serenedb/tree/main/examples/demo2): the same search over a SereneDB table.
- [demo3](https://github.com/serenedb/serenedb/tree/main/examples/demo3): a tour of the full-text search features, over movie reviews on Hugging Face.
- [demo4](https://github.com/serenedb/serenedb/tree/main/examples/demo4): vector and hybrid search over 100,000 DBpedia abstracts that come with embeddings, so it needs no embedding endpoint.
- [demo5](https://github.com/serenedb/serenedb/tree/main/examples/demo5): semantic search over arXiv abstracts, with embeddings from `ai_embed`. It needs a Google Gemini API key.
- [demo6](https://github.com/serenedb/serenedb/tree/main/examples/demo6): code search with the `sparse_ngram` tokenizer, and statistics over programming contest solutions.
- [demo7](https://github.com/serenedb/serenedb/tree/main/examples/demo7): support tickets that `ai_system_one` sorts as they are inserted. It needs an OpenRouter API key.

Each demo is a `demo.sql` script for `psql`. Some also have a `bootstrap.sql` that loads the data, to run once before `demo.sql`; the demo's README says what it needs. To run demo0:

```sh
curl -O https://raw.githubusercontent.com/serenedb/serenedb/main/examples/demo0/demo.sql
psql -h localhost -p 7890 -U postgres -f demo.sql
```

## Next steps

Start with the concepts, then read about the search type you need:

- [Inverted Index](../sql/indexes/inverted/index.md) — how it works, the query model, mixing field types in one index
- [Text Analysis](../sql/indexes/inverted/text-analysis.md) — dictionaries, tokenizers and the index-time = query-time rule
- [What to Index](../sql/indexes/inverted/modeling.md) — columns, expressions and JSON

Query types:

- [Full-Text Search](../sql/indexes/inverted/full-text-search.md) — phrases, fuzzy and boolean queries with the `@@` operator
- [Ranking](../sql/indexes/inverted/ranking.md) — BM25 and other scorers, boosting, top-K / WAND
- [Vector Search](../sql/indexes/inverted/vector-search.md) — IVF and HNSW indexing, kNN and range search
- [Hybrid Search](../sql/indexes/inverted/hybrid-search.md) — combine full-text filters with vector ranking
- [Geospatial Search](../sql/indexes/inverted/geospatial-search.md) — `ST_*` predicates over GeoJSON / `GEOMETRY`

Going further:

- [Indexing External Data](../sql/indexes/inverted/external-data.md) — search Parquet, CSV or Iceberg data without loading it
- [S3 and S3-compatible storage](../data/object-storage/index.md) — read and write files in object storage
- [Maintenance & Introspection](../sql/indexes/inverted/maintenance.md) — flushing, compaction and inspecting indexes
- [Migrating from Elasticsearch](../sql/indexes/inverted/migrating-from-elasticsearch.md) — feature mapping, including aggregations
- [AI Functions](../sql/functions/ai.md) — generate embeddings with `ai_embed`
