---
redirect_from:
    - /docs/sql/indexes/inverted/external-data
    - /docs/cookbook/search/indexing-external-data
title: Inverted Index over External Data
sidebar_label: Search files and data lakes
description: "Search Parquet, CSV, JSON or Iceberg files on disk or S3, and attached PostgreSQL or ClickHouse tables, through an inverted index over a view."
sidebar_position: 15
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

**Search your data lake in place — no ETL.** An [inverted index](./index.md) can be built directly over **external files** — Parquet, CSV, JSON and Iceberg, on local disk or S3 — so you get full-text, [vector](./vector-search.md) and [geospatial](./geospatial-search.md) search over data that **never gets copied into the database**, with phrase queries, fuzzy matching and relevance ranking as on a table. You point a [view](./views.md) at a reader function and index the view; the rows stay in the files, and only the search postings are built.

```mermaid
flowchart LR
    subgraph lake["data lake · S3 or local disk"]
        direction TB
        pq["Parquet"]
        cj["CSV · JSON"]
        ic["Iceberg"]
    end
    lake -->|"VIEW over a reader"| v["view"]
    v -->|"CREATE INDEX USING inverted"| idx[("inverted index")]
    idx --> q["full-text · vector · geo search"]
```

This is **zero-ETL search**: no pipeline to move data into a search engine, no second copy to keep in sync, no separate cluster. The files remain the source of truth; the index is a searchable view over them. It is ideal for log and event lakes, document and embedding archives, and any large Parquet/Iceberg dataset you want to search without an ingest step. [Search over Iceberg](./recipes/indexing/iceberg.md) keeps such an index fresh over an Iceberg table that other engines write to, and [Vector Search over Parquet Files](./recipes/indexing/vectors-in-parquet.md) runs nearest-neighbor search over embeddings stored in Parquet.

[Data lake search engine](https://serenedb.com/use-cases/search-over-data-lake) shows the same approach on Parquet files in S3, from the files to a ranked query.

The same applies to data that lives in another **database** rather than in files: a table in an attached PostgreSQL or ClickHouse instance can be indexed the same way — see [External databases](#external-databases).

## Supported sources

| Source | Reader | Notes |
|---|---|---|
| Parquet | `read_parquet` / `parquet_scan` | Single file or glob; `file_row_number` PK |
| CSV | `read_csv` / `read_csv_auto` | Byte-offset PK; full reader-option support |
| JSON / NDJSON | `read_json` / `read_ndjson` (`*_auto`) | Byte-offset PK |
| Arrow IPC | `read_arrow` | File or stream format; single file or glob; `file_row_number` PK |
| Avro | `read_avro` | Single file or glob; `file_row_number` PK |
| Iceberg | Catalog table via [`CREATE SERVER`](../reference/sql/statements/create-server.md) (recommended) / `iceberg_scan(...)` | Snapshot at build time; name catalog tables in full — see [Referencing the source](./views.md#referencing-the-source) |
| Attached PostgreSQL | `ATTACH` / [`CREATE SERVER`](../reference/sql/statements/create-server.md) | Keyed on the primary key, or on the `ctid` of a table without one; see [External databases](#external-databases) |
| Attached ClickHouse | `ATTACH` / [`CREATE SERVER`](../reference/sql/statements/create-server.md) | Keyed on the engine's primary key; see [External databases](#external-databases) |
| Text / blobs | `read_text` / `read_blob` | One document per file (or per glob entry) |
| Markdown | `read_markdown` / `read_markdown_sections` / `read_markdown_blocks` | A document, section or block per row; `file_row_number` PK |

Local paths and `s3://` URLs (via httpfs) both work, as do **globs** (`'…/*.parquet'`) spanning thousands of files across a partitioned dataset. Pass a single path or glob: a list of files makes the view [generic](./views.md#keeping-a-view-on-the-fast-path).

<a id="expose-the-files-through-a-view"></a>

## How it works

The examples below search three log lines. The setup writes them to a Parquet file and a CSV file in the server's `/tmp` directory; run it in an empty database, and every example on the page runs in order:

<details>
<summary>Setup: sample files</summary>

<SqlLogicTest id="search/files-and-data-lakes/setup" />

</details>

Define a view over the reader, then create the index on the view. The reader's row identity (`file_row_number`, byte offset or a `(file_index, position)` pair for globs) is detected automatically — no `WITH (pk = ...)` needed:

<SqlLogicTest id="search/files-and-data-lakes/example_001" />

Files on S3 work the same way, and a glob reads a whole partitioned dataset: `read_parquet('s3://my-bucket/logs/2025/*.parquet')`.

CSV files work the same way, and so does a local glob such as `read_csv('/data/logs/*.csv')`:

<SqlLogicTest id="search/files-and-data-lakes/example_002" />

<a id="create-a-text-search-dictionary"></a>

<a id="build-an-inverted-index"></a>

Attach a [text search dictionary](./text-analysis.md) to the text columns and build the index. Columns without a dictionary are indexed verbatim:

<SqlLogicTest id="search/files-and-data-lakes/example_003" />

<SqlLogicTest id="search/files-and-data-lakes/example_004" />

<a id="query-the-index"></a>

Then query the index by name, exactly like any other inverted index:

<SqlLogicTest id="search/files-and-data-lakes/example_005" />

Only the columns the index needs are read from the files at build time — projection and predicate pruning are pushed into the reader, so indexing a wide Parquet dataset touches just the indexed columns. See [Indexing Views](./views.md) for the underlying fast-path, row-identity and materialization rules.

## External databases

The source does not have to be a file. An inverted index can be built over a table in an **attached PostgreSQL or ClickHouse database** — reached with [`ATTACH`](../reference/sql/statements/attach.md) until `DETACH` or a restart of the server, or with a persistent [`CREATE SERVER`](../reference/sql/statements/create-server.md). Point a view at the remote table and index the view: the postings are built and stored in SereneDB, while the rows stay in the remote engine.

```sql
CREATE SERVER analytics FOREIGN DATA WRAPPER clickhouse_fdw
  OPTIONS (host 'clickhouse.internal', port '8123', database 'events');

CREATE VIEW pageviews_v AS
  SELECT id, body, views FROM analytics.events.pageviews;

-- `en` is a text search dictionary; see Text Analysis.
CREATE INDEX pageviews_idx ON pageviews_v USING inverted(body en);
```

The index holds the key of every row, and a search reads the rows it returns from the remote table **by that key**. A row that is no longer in the remote table is left out, and so is a row with a `NULL` in its key. What the key *is* matters.

### The default key

| Source | Key used | Notes |
|---|---|---|
| Attached PostgreSQL table with a primary key | The primary-key columns | Updates of other columns and `VACUUM` don't change it. |
| Attached PostgreSQL table without a primary key | The row's `ctid` | An `UPDATE` moves the row to another `ctid`, `VACUUM` frees the old one for other rows, and a change that rewrites the table, like a new `bigserial` column, moves all rows. After them a search can miss the row or return another one until [`REINDEX INDEX`](./views.md#refreshing-the-index). |
| Attached PostgreSQL view, foreign table, partitioned table or table with child tables, without a primary key | None | A `ctid` doesn't identify a row there: `CREATE INDEX` fails and asks for [`key_columns`](#overriding-the-key-with-key_columns). |
| Attached ClickHouse table | The table's primary-key columns, in order | The whole `ORDER BY` / `PRIMARY KEY` tuple is used, at whatever arity and column types it has — composite keys are the norm in ClickHouse. |

An index keeps the key it was built with. A primary key that the remote table gets later doesn't stop a search; [the index moves to it](../integrations/databases/postgresql.md#remote-changes) with a `REINDEX INDEX`. When a key column is gone or has another type, a search that fetches rows fails and asks for a `REINDEX INDEX`; counts, scores and `INCLUDE`d columns still come off the index. When the type of an `INCLUDE`d column changes, every search over the index asks for it, and when the type of an indexed column changes, a search that filters by it does. Any other column of the remote table can change its type without a `REINDEX INDEX`: [one search fails](../integrations/databases/postgresql.md#remote-changes), and the next one returns the new values.

An index over an attached PostgreSQL table that an older SereneDB release created without `key_columns` needs one `REINDEX INDEX` after the upgrade. Over a partitioned table without a primary key, drop the index and create it with `key_columns`.

<DocCallout type="attention">

A ClickHouse table with **no primary-key metadata** is not a fast-path source: there is no key to re-fetch by. The index still builds and `COUNT(*)`, `@@` filters and [BM25](./relevance.md) scores still come off it, but selecting a column the index doesn't store, an indexed text, numeric or temporal column too, raises the [materialization error](./views.md#generic-views). The index stores only `INCLUDE`d columns, `included()` expressions, vector columns, and geo columns indexed with `encode_geopoint` or with the default `source` coding of `encode_geojson`. The same applies to a view over a connector *query function* (`clickhouse_query(…)`, `postgres_query(…)`) — a query result carries no table metadata. Use [`INCLUDE`](./views.md#include-columns) columns in that case.

</DocCallout>

### Overriding the key with `key_columns`

`WITH (key_columns = '…')` names the columns to key on explicitly, taking precedence over the connector default:

```sql
CREATE VIEW shards_v AS SELECT shard, id, body, views FROM analytics.default.shards;

CREATE INDEX shards_idx ON shards_v
  USING inverted(body en)
  WITH (key_columns = 'shard, id');
```

- The value is a **comma-separated list of column names** of the source table (surrounding whitespace is ignored).
- Any arity and any column types work. The key columns are stored together as a single struct column of their own types, so nothing has to be a 64-bit integer — a `(VARCHAR, BIGINT)` key is as valid as a single `UInt8`.
- The columns have to identify a single row. When two rows of the remote table have the same key, a search that reads one of them fails and names the key columns.
- A PostgreSQL `numeric` column without a declared precision is compared to ten decimal places: a value with more of them finds no row.

Reach for it when the remote table has no primary key to fall back on, or when the engine key is not the key you want to re-fetch by.

<DocCallout type="attention">

The default key of a ClickHouse table is its sorting key, which **is not unique**. When a search fetches a row and another row of the table has the same key, the search ends in an error, until the index is created with `key_columns` that are genuinely unique. [`INCLUDE`d](./views.md#include-columns) columns are read from the index and don't need the key.

Naming a column that does not exist on the source table does not fail the `CREATE INDEX` — it leaves the index with no usable key, so materialization then raises the not-supported error. Check the column names.

</DocCallout>

`key_columns` only affects attached PostgreSQL and ClickHouse tables. It is accepted on other source kinds but has no effect there, since their row identity is always derived automatically (see [Row identity](./views.md#row-identity)).

## Reader parameters

Reader options are preserved: the same parameters used to build the index are replayed when columns are [materialized](./views.md#materializing-real-columns). CSV options (`delim`, `header`, `quote`, `nullstr`, `skip`, `compression`, `columns`, `types`, `dateformat`, …), JSON options (`format`, `records`, `columns`, `maximum_object_size`, …) and Parquet options (`binary_as_string`, `hive_partitioning`, `file_row_number`, …) all round-trip.

<DocCallout type="attention">

Compressed files are re-read like plain ones, for every reader. Unknown reader arguments fail when the view is created.

</DocCallout>

<a id="refresh-the-index"></a>

## Freshness

An external-data index holds a snapshot of the postings; it does not follow changes to the files on its own. `REINDEX INDEX <name>` brings it up to date in one pass, indexing only the files that appeared, changed or disappeared behind a glob and only the snapshot difference of an Iceberg table. The `reindex_interval` index option runs the same pass on a timer. See [Refreshing the index](./views.md#refreshing-the-index) for what each source supports.

<SqlLogicTest id="search/files-and-data-lakes/example_006" />

Materialized column *values* are read live from the current files, so counts and scores reflect the build-time snapshot while a materialized column reflects the file as it is now. A row removed from the source is left out of the result, never returned as `NULL`, and a file rewritten with rows removed shifts the rows after them; see [Materializing real columns](./views.md#materializing-real-columns). Here the last row of the file is removed after the index was built:

<SqlLogicTest id="search/views/deleted_source_row" />

The same split applies to an [external database](#external-databases): rows are re-fetched **by key**, so a row deleted on the remote since the index was built is absent from the result, and the rows that remain keep their keys. A query that materializes columns can therefore return fewer rows than a `COUNT(*)` off the same index, or more if several remote rows share one key (see the note on ClickHouse keys above).

## Use cases

- **Log analysis** — search through terabytes of Parquet log files on S3 without loading them into the database.
- **Data lake search** — add full-text search to your existing data lake files.
- **Archival queries** — index historical data that rarely changes but needs to be searchable.
- **Hybrid pipelines** — combine external data with local tables in the same query.

## See also

- [Indexing Views](./views.md) — row identity, fast paths, materialization
- [`CREATE SERVER`](../reference/sql/statements/create-server.md) — persistent foreign servers over PostgreSQL, ClickHouse, Iceberg REST catalogs and other SereneDB databases
- [Inverted Index](./index.md) · [Full-Text Search](./full-text-search.md) · [Vector Search](./vector-search.md) · [Geospatial Search](./geospatial-search.md)
- [Working with Parquet](../data/formats/parquet.md) · [COPY](../reference/sql/statements/copy.md)
- [CREATE INDEX](../reference/sql/statements/create-index.md) · [CREATE TEXT SEARCH DICTIONARY](../reference/sql/statements/create-text-search-dictionary/index.md)