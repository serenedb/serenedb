---
redirect_from:
    - /docs/cookbook/search/iceberg-insert-to-searchable
title: Search over Iceberg
description: "Keep a full-text and vector search index over an Iceberg table that any engine writes to, and refresh it with REINDEX after inserts, updates and deletes."
sidebar_position: 2
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Search over Iceberg: insert → searchable

An Iceberg table in your own object storage is the source of truth; SereneDB keeps a derived search index over it. Any engine — Spark, BigQuery, Flink, SereneDB itself — writes rows to the table; one `REINDEX` makes everything committed before it searchable, atomically. Full-text (BM25), vector similarity and hybrid queries then run against the index in one SQL statement.

[Data lake search engine](https://serenedb.com/use-cases/search-over-data-lake) covers search over Parquet and Iceberg files in place more broadly.

```mermaid
flowchart LR
    w["writers<br/>Spark · BigQuery · SereneDB · any engine"] -->|"INSERT / UPDATE / DELETE<br/>atomic commits"| t[("Iceberg table<br/>object storage + REST catalog")]
    t -->|"REINDEX INDEX<br/>the freshness barrier"| idx[("inverted index<br/>BM25 · IVF vectors · filters")]
    q["queries<br/>full-text · semantic · hybrid"] --> idx
    idx -.->|"columns the index does not store:<br/>fetched per matched row"| t
```

What lives where:

- **The Iceberg table** (your bucket, your catalog) holds the rows — text, metadata, embeddings — as plain Parquet. It stays fully yours: every engine can read and write it, and `REINDEX` picks up foreign commits, updates and deletes the same way.
- **SereneDB** holds only the derived index (term dictionaries, vector structures and any `INCLUDE`d columns) on local disk. There is no second copy of the corpus — lose the node, rebuild the index from the table. Every other column, an indexed text or numeric one too, is still selectable: it is materialized from the source Parquet at query time, only for the rows a query matched.

## How REINDEX refreshes

`REINDEX INDEX <name>` runs one pass: it compares the current source state against what the index holds, applies the difference, and publishes atomically — readers see the previous complete state or the new one, never a partial index. Iceberg tables and file globs refresh **incrementally** (only the difference is indexed); other sources rebuild in full — the [per-source table in the reference](../../views.md#refreshing-the-index) has the details.

The rest of this page builds both delta roads from zero — first the Iceberg pipeline, then the same lifecycle over a plain directory of files.

## Connect the object store

The warehouse data lives in object storage; give SereneDB credentials for it. A `PERSISTENT SECRET` survives restarts:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_secret" />

## Attach the catalog

`CREATE SERVER` makes the tables of an Iceberg REST catalog queryable as `chunks_catalog.⟨namespace⟩.⟨table⟩`. The server is stored in the SereneDB catalog, so everything built on it survives restarts unattended. With `max_staleness`, queries use what SereneDB knows of a table for that long before they ask the catalog again:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_server" />

## Create the table

Skip this if the table already exists — the point of the pattern is that any engine may own it. Created from SereneDB it is a regular Iceberg table like any other:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_table" />

## Index it

Expose the table through a view, which casts the embedding list to a fixed-size vector. Searches that the index answers alone never ask the catalog ([Referencing the source](../../views.md#referencing-the-source)). Then index the view: filter columns as plain terms, the text column through an analyzer for BM25, the vector column with IVF for similarity search. See [Indexes over views](../../views.md) for everything the index can do:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_index" />

## The freshness barrier

Writers commit batches to the table; `REINDEX INDEX` runs one pass and returns only when everything committed before it is searchable. That makes freshness a one-statement barrier in any pipeline — load the data, run `REINDEX`, start the consumers:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_barrier" />

Everything from the batch is now in the index:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_barrier_check" />

## New data keeps arriving

Each commit adds Parquet files to the table; the next pass indexes **only those** — the three rows already indexed above are not re-read:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_add" />

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_add_check" />

To run the pass on a schedule instead of by hand, set the [`reindex_interval`](../../views.md#automatic-refresh) index option — the loop survives server restarts.

## Query

Vector similarity, scoped to a filter — the index finds and ranks the matches, and the columns they return are read from the source Parquet for those rows only:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_semantic" />

Hybrid — full-text filter plus semantic ranking in one statement:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_hybrid" />

A column the index does not cover at all (`uri` here) is fetched the same way, only for the matched rows:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_materialize" />

## Updates

Rewrite rows in the table — from SereneDB or any other engine — and the next pass reindexes just the affected files:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_update" />

The search sees the new text, not the old:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_update_check" />

## Deletes

Deletes are the same story. Drop one document:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_delete" />

Its rows are gone; everything else never left the index:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_delete_check" />

## The same over plain files

No catalog at all — a directory of Parquet (or CSV, JSON) files behaves the same way, locally or on S3. Index a view over a glob:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_glob_setup" />

A new file lands in the directory — the pass picks up **just that file**:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_glob_add" />

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_glob_add_check" />

A file disappears — the next pass drops its rows:

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_glob_remove" />

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_glob_remove_reindex" />

<SqlLogicTest id="cookbook/search/insert_to_searchable_iceberg/example_glob_remove_check" />
