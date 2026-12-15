---
redirect_from:
    - /docs/sql/indexes/inverted
title: Inverted Index
description: "The inverted index serves full-text, vector and geospatial search in SereneDB. Create one with CREATE INDEX, set a dictionary per column, and query it by name."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

An **inverted index** maps each token back to the rows that contain it. Instead of scanning every row, the engine looks up the query's tokens and jumps straight to the matching rows — which is what makes full-text search fast. Beyond text, the same index also powers [vector / approximate-nearest-neighbor search](./vector-search.md) and [geospatial search](./geospatial-search.md).

```mermaid
flowchart LR
    docs["rows<br/>1 · quick brown fox<br/>2 · quick red fox"] -->|analyze| post
    subgraph post["inverted index · term → row ids"]
        direction TB
        pq["quick → 1, 2"]
        pb["brown → 1"]
        pr["red → 2"]
        pf["fox → 1, 2"]
    end
    q["query · fox"] -->|same analysis| pf
    pf -->|matches| res["rows 1, 2"]
```

The guiding principle is that **the same analysis is applied at index time and at query time** (see [Text Analysis](./text-analysis.md)). The [text search dictionary](./text-analysis.md) attached to a column decides how its text is split into tokens and normalized; that identical pipeline runs on the query, so the search terms always match the stored tokens even when the surface forms differ.

## Choosing a search type

One inverted index can serve several kinds of search, each documented on its own page:

| You want to… | Use | Page |
|---|---|---|
| Match natural-language text, rank by relevance | Full-text search (`@@`, BM25) | [Full-Text Search](./full-text-search.md) · [Ranking](./relevance.md) |
| Find nearest vectors / semantic similarity | Vector / ANN search (IVF, HNSW) | [Vector Search](./vector-search.md) |
| Combine a lexical signal with a vector signal | Hybrid search | [Hybrid Search](./hybrid-search.md) |
| Query points, shapes and distances | Geospatial search (`ST_*`) | [Geospatial Search](./geospatial-search.md) |
| Match exact values, ids, tags, enums | Verbatim columns + range predicates | [Full-Text Search](./full-text-search.md#range-queries) |

## Creating an inverted index

An inverted index is created with [`CREATE INDEX`](../reference/sql/statements/create-index.md); `USING inverted` names it explicitly and is optional. The example below indexes two text columns with a dictionary, then queries the index by name:

<SqlLogicTest id="search/index/example_001" />

This page covers the concepts. For the complete `CREATE INDEX … USING inverted` grammar — every operator-class option, `INCLUDE` codec, index `WITH` option and supported column type — see the [statement reference](../reference/sql/statements/create-index.md).

A trailing `WHERE <predicate>` builds a [partial index](../reference/sql/statements/create-index.md#partial-indexes) that contains only the matching rows; DML keeps membership current as rows cross the predicate boundary.

<DocCallout type="tip">

The index is part of its table: a search sees the rows its transaction's snapshot sees, like a scan of the table, so it finds the rows committed before the snapshot was taken, and the transaction finds its own rows through the index before it commits. See [Maintenance](./visibility-and-maintenance.md) for visibility and compaction.

</DocCallout>

## Operator classes and fields

Each indexed column carries its **own operator class** — the `column [dictionary]` form in the column list tells the index how to analyze and store *that* column. Only the built-in operator classes `ivf (...)`, `hnsw (...)` and `included (...)` take options, in parentheses after the name; a column's [feature flags](./text-analysis.md#token-positions-and-feature-flags) come from its dictionary. Different columns in the same index can use different operator classes:

- a column with a **dictionary** is analyzed into tokens (full-text);
- a column with **no dictionary** is indexed verbatim — one token per value — giving exact, case-sensitive matching, ideal for ids, tags and enum-like categories;
- a numeric, `UUID` or temporal column is indexed for [exact and range queries](./full-text-search.md#range-queries);
- an `INET` or `CIDR` column, indexed with no dictionary, serves equality, range and network-containment predicates (see [`INET` indexing](../reference/sql/types/inet.md#indexing));
- a `FLOAT[N]` column with `ivf (...)` or `hnsw (...)` is indexed for [vector search](./vector-search.md), and a `JSON`/`GEOMETRY` column with a geo dictionary for [geospatial search](./geospatial-search.md).

The example below puts an analyzed column (`name`) and a verbatim column (`category`) in one index:

<SqlLogicTest id="search/index/example_003" />

Because operator classes are per-column, a single index can mix full-text, verbatim and numeric (and vector and geo) columns, and a query can constrain several of them at once:

<SqlLogicTest id="search/index/example_006" />

<DocCallout type="tip">

**Field order does not matter.** Unlike a composite B-tree index, where column order is significant and only a query constraining a *leading prefix* of the columns can use the index, an inverted index indexes each field independently: the order of fields in `USING inverted (...)` carries no meaning, and a query may constrain **any subset of the indexed fields, in any combination**, and still be served entirely by the index.

</DocCallout>

<DocCallout type="tip">

**Analyzed vs. verbatim.** A column *with* a dictionary is tokenized and normalized, so `'Running Shoes'` matches `shoes`. A column *without* a dictionary stores the value verbatim, so it only matches the exact string. Choose verbatim for identifiers, codes and categories; choose a dictionary for natural-language text. See [Text Analysis](./text-analysis.md).

</DocCallout>

## Querying an inverted index

An inverted index behaves as a **queryable relation**: full-text, verbatim, range and geospatial predicates are issued by selecting **from the index by name**, or from its table, with the [`@@` match operator](./full-text-search.md) on the indexed column.

```mermaid
flowchart LR
    q["col @@ 'fox'"] -->|index analyzes 'fox'| idx[("articles_idx")]
    idx --> ids["row ids"]
    ids --> rows["matching rows + INCLUDEd columns"]
```

```sql
SELECT id, title
FROM articles_idx          -- the index, by name
WHERE body @@ 'search';    -- @@ match on an indexed column
```

A `TSQUERY` predicate (`@@`, `ST_*`, range functions) needs **a column an inverted index covers**: it resolves against the table itself and against the index relation, and raises an error on any other column. [Vector kNN](./vector-search.md) reads the index the same way, against the table and against the index relation; without a matching vector index on the column, `ORDER BY emb <-> $q LIMIT k` still answers, from a full scan of the table.

When a `WHERE` combines predicates on several columns of a table, each segment answers the most selective of them from the index and checks a predicate that matches many more rows on the column values of the rows the others matched, where that costs less than reading it from the index: a rare value combined with a wide range or a common value reads only the rows of the rare value. Predicates the index alone can answer, such as a full-text `@@` match, are always taken from the index. `EXPLAIN` lists the predicates answered either way as the scan's `Index or Column Filter`, and [`EXPLAIN ANALYZE`](../analytics/performance/query-plans.md) shows the ones checked on columns under `Column Filter`, each with the number of segments that checked it.

<DocCallout type="tip">

**Filtering vs. ranking.** `WHERE col @@ query` is a yes/no filter (does the row match?). Relevance is separate: order matches with a scorer such as `ORDER BY BM25(idx.tableoid) DESC` — see [Ranking](./relevance.md).

</DocCallout>

## Indexed vs. `INCLUDE`d columns

Columns in the `USING inverted (...)` list are **indexed** — searchable with `@@`. Columns in the `INCLUDE (...)` list are **stored but not indexed**: they cannot be searched, but they can be returned by a query against the index, avoiding a separate lookup against the base table.

<SqlLogicTest id="search/index/example_002" />

See [What to Index](./what-to-index.md) for choosing indexed vs. `INCLUDE`d columns, indexing expressions and JSON, and sizing trade-offs.

## Indexing a table or a view

An inverted index can be built over a base **table** or a **view**:

- **Tables** need no `PRIMARY KEY`: the index is part of the table and changes with it, transaction by transaction.
- **Views** let you index data the database does not own a primary copy of — including [external Parquet/CSV/JSON files](./files-and-data-lakes.md) on disk or S3. A view-backed index holds a snapshot of its source that `REINDEX INDEX` or the `reindex_interval` option refreshes; see [Refreshing the index](./views.md#refreshing-the-index).

<SqlLogicTest id="search/index/example_005" />

See [Indexing Views](./views.md) and [Indexing External Data](./files-and-data-lakes.md).

## Lifecycle

An inverted index on a table is **transactional**: it changes in the same transactions as the table and at the same isolation level, so a search sees exactly the rows a scan of the table sees. Compaction merges segments in the background. See [Maintenance & Introspection](./visibility-and-maintenance.md) for compaction, statistics and how to inspect an index.

## Limitations

- Indexed expressions cannot contain aggregates, window functions, subqueries, volatile functions (e.g. `random()`) or functions that read the clock, the session or the catalog (e.g. `now()`, `current_user`).
- Columns of type `BIGNUM`, `INTERVAL`, `BIT`, `ENUM`, `MAP`, `UNION`, `VARIANT` or `STRUCT` (`ROW(...)`) cannot be searchable keys, and neither can arrays of these types, arrays of arrays or `GEOMETRY` arrays. A `GEOMETRY` column is a key only with a [geo dictionary](./geospatial-search.md). `INCLUDE` stores values of every one of these types. With `USING inverted` such a column fails the statement; a `CREATE INDEX` on a table without `USING inverted` stores it in the index instead, and `CREATE UNIQUE INDEX` still enforces its uniqueness.
- A column or expression takes at most one dictionary as a searchable key: listing it again without a dictionary or with `included()` is allowed, while listing it with a second dictionary, or with a dictionary next to its bare form, fails.

## See also

- [Text Analysis](./text-analysis.md) · [What to Index](./what-to-index.md)
- [Full-Text Search](./full-text-search.md) · [Ranking](./relevance.md) · [Vector Search](./vector-search.md) · [Hybrid Search](./hybrid-search.md) · [Geospatial Search](./geospatial-search.md)
- [Indexing Views](./views.md) · [Indexing External Data](./files-and-data-lakes.md) · [Maintenance & Introspection](./visibility-and-maintenance.md)
- [`CREATE INDEX … USING inverted`](../reference/sql/statements/create-index.md) — full syntax reference
- [Migrating from Elasticsearch](../get-started/migration/elasticsearch.md) · [Search cookbook](./recipes/index.md)
- [Benchmarks](../resources/benchmarks.md): SereneDB against Lucene, Tantivy and Elasticsearch on search queries
