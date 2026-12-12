---
title: Indexing Views
description: "Create an inverted index on a view and run full-text search and BM25 ranking over joins, projections or files. Facet over it and save searches as views."
sidebar_position: 31
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Indexing Views

An [inverted index](../../search/index.md) in SereneDB is a named relation, and you can build it on a [view](../../sql/indexes/inverted/views.md) just as easily as on a table. That is the hook for searching anything a view can express: a projection of a table, a join, a union or a pile of [Parquet and CSV files](./indexing-external-data.md). You point the index at the view and query the index relation, and every search feature works the same as on a table.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="cookbook/search/indexing-views/setup" />

</details>

## Index a view and search it

Build the index on the view with `CREATE INDEX ... ON v_docs USING inverted(...)`, then query the index relation `v_docs_idx`. Full-text `@@` and [BM25](../../search/bm25-vs-tf-idf.md) ranking work exactly as they do on a table-backed index. The view here reads a table, so the index [`INCLUDE`s](../../sql/indexes/inverted/views.md#include-columns) the columns the queries return; over [files](./indexing-external-data.md) the columns it does not store are read live from the source instead.

<SqlLogicTest id="cookbook/search/indexing-views/example_001" />

## Facet through it

`GROUP BY` and the [`ts_dict_*`](../../reference/sql/functions/search/term-dictionary.md) aggregates read that same index, so faceting a search over a view is no different from faceting one over a table.

<SqlLogicTest id="cookbook/search/indexing-views/example_002" />

## A reusable saved search

Wrap a search in a view and it becomes a named query you point applications at. Callers add their own predicates on top and they fuse into the same index scan, so `recent_hits` filtered by category stays a single indexed lookup, not a scan over the results. Re-point it with `CREATE OR REPLACE VIEW` when you want the name to follow a new search, which is how you stand in for an index alias.

<SqlLogicTest id="cookbook/search/indexing-views/example_003" />

## No materialized views

SereneDB has no `MATERIALIZED VIEW`. You do not need one here: an index on a view that `INCLUDE`s the columns you return already holds a searchable snapshot of the view that only moves when you run `REINDEX INDEX` or set `reindex_interval`, which covers the usual reason to reach for a materialized view in the first place.

## See also

- [Indexing Views](../../sql/indexes/inverted/views.md): the reference on building an index over a view, including which views read columns live from their source
- [Indexing External Data](./indexing-external-data.md): the real payoff, an index over a view of Parquet, CSV or S3 files
- [Migrating from Elasticsearch](../../get-started/migration/elasticsearch.md): where index aliases map to views
