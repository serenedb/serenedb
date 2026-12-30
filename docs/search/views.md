---
redirect_from:
    - /docs/sql/indexes/inverted/views
    - /docs/cookbook/search/indexing-views
title: Inverted Index over Views
sidebar_label: Index a view
description: "Build an inverted index over a view of a table, a join or files, then search, rank and facet it. See how rows are identified and how REINDEX refreshes it."
sidebar_position: 14
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

An [inverted index](./index.md) can be built over a **view**, not just a base table. The index is a named relation: you point it at the view and query the index relation, and every search feature works the same as on a table. That is the hook for searching anything a view can express: a projection of a table, a join, a union or a pile of Parquet and CSV files. It is also how SereneDB searches data it does not own a primary copy of — most importantly [external files](./files-and-data-lakes.md) (Parquet, CSV, JSON on disk or S3) exposed through a view.

A view has no primary key of its own, so two things have to be resolved: a **row identity** (so each indexed document can be located again) and, when a query needs a column the index does not hold, a way to **fetch that column on demand**. SereneDB handles both through a *fast-path source*.

```mermaid
flowchart LR
    src["view source<br/>table · Parquet · CSV · JSON"] -->|"CREATE INDEX<br/>snapshot postings"| idx[("inverted index<br/>+ row identity")]
    q["query"] --> idx
    idx -->|"counts · scores · stored columns"| fast["answered from the index"]
    idx -->|"other columns: fetch by row identity"| mat["materialized live from source"]
    mat -.->|read live| src
```

Counts, relevance scores and the columns the index stores come straight from the frozen index. It stores `INCLUDE`d columns, `included()` expressions, vector columns, `GEOMETRY` and `GEOGRAPHY` columns, and `JSON` columns whose geo dictionary keeps the source value: `encode_geopoint`, or `encode_geojson` with its default `source` coding. Every *other* column, indexed text, numeric and temporal columns too, is fetched live from the source by row identity at query time. That split — stored columns frozen, the rest live — is the whole model.

<DocCallout type="tip">

A view-backed index stores a **frozen snapshot of the postings** taken at `CREATE INDEX` time — it does not track later changes to the source. Column *values*, however, are read **live** from the source when a query materializes them, and from a file only while it is the one the index was built from (see [Materializing real columns](#materializing-real-columns)).

</DocCallout>

## Search a view of a table

The next sections search a view over a table of documents.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="search/views-examples/setup" />

</details>

### Index a view and search it

Build the index on the view with `CREATE INDEX ... ON v_docs USING inverted(...)`, then query the index relation `v_docs_idx`. Full-text `@@` and [BM25](./bm25-vs-tf-idf.md) ranking work exactly as they do on a table-backed index. The view here reads a table, so the index [`INCLUDE`s](#include-columns) the columns the queries return; over [files](./files-and-data-lakes.md) the columns it does not store are read live from the source instead.

<SqlLogicTest id="search/views-examples/example_001" />

### Facet through it

`GROUP BY` and the [`ts_dict_*`](../reference/sql/functions/search/term-dictionary.md) aggregates read that same index, so faceting a search over a view is no different from faceting one over a table.

<SqlLogicTest id="search/views-examples/example_002" />

### A reusable saved search

Wrap a search in a view and it becomes a named query you point applications at. Callers add their own predicates on top and they fuse into the same index scan, so `recent_hits` filtered by category stays a single indexed lookup, not a scan over the results. Re-point it with `CREATE OR REPLACE VIEW` when you want the name to follow a new search, which is how you stand in for an index alias ([Migrating from Elasticsearch](../get-started/migration/elasticsearch/index.md) maps index aliases to views).

<SqlLogicTest id="search/views-examples/example_003" />

To match an incoming document against many stored queries instead, as alerts do, see [Saved Searches](./recipes/results/saved-searches.md).

### No materialized views

SereneDB has no `MATERIALIZED VIEW`. You do not need one here: an index on a view that `INCLUDE`s the columns you return already holds a searchable snapshot of the view that only moves when you run `REINDEX INDEX` or set `reindex_interval`, which covers the usual reason to reach for a materialized view in the first place.

## Index a view of files

All examples below use this setup — a Parquet file and a view over it:

<SqlLogicTest id="search/views/setup" />

## Row identity

How the index derives a stable per-row identity depends on the view body:

| View body | Row identity | Can be overridden |
|---|---|---|
| `SELECT … FROM read_parquet('file')` or `read_arrow('file')` | The reader's `file_row_number` | — |
| `read_csv` / `read_json` single file | The byte offset within the file | — |
| `read_avro` single file | The reader's `file_row_number`, which identifies the record in its file | — |
| `read_binary` single file | The reader's `file_row_number`, the byte offset where the row starts | — |
| Reader over a **glob** (`'…/*.parquet'`) | `(file_index, position)` pair | — |
| Iceberg table | `(file_index, row)` pair | — |
| Attached **PostgreSQL** table | The primary key, or the remote `ctid` without one | `WITH (key_columns = '…')` |
| Attached **ClickHouse** table | The engine's primary-key columns | `WITH (key_columns = '…')` |
| Generic body (a SereneDB table, inline `VALUES`, `UNION ALL`, joins) | None; see [Generic views](#generic-views) | — |

Row identity is always derived automatically — there is no `pk` index option. The only sources that accept an explicit key are [attached external databases](./files-and-data-lakes.md#external-databases), via `key_columns`.

## Fast-path sources

A **fast-path source** is a view body SereneDB recognizes well enough to both derive the row identity and re-read columns by it later. The recognized sources are: `read_parquet` / `read_arrow` / `read_csv` / `read_json` / `read_avro` / [`read_binary`](../data/formats/postgres-binary.md) (and their `*_auto` / `parquet_scan` / `read_ndjson` variants), `read_json_objects` / `read_json_objects_auto` / `read_ndjson_objects`, `read_text`, `read_blob`, `read_markdown` / `read_markdown_sections` / `read_markdown_blocks`, `read_flatgeobuf`, `read_shapefile`, `read_osm`, Iceberg tables and [attached PostgreSQL and ClickHouse tables](./files-and-data-lakes.md#external-databases).

The view body may shape the source and still qualify as fast-path:

- a column subset, reordering or renaming (`SELECT body, id FROM …`, `SELECT a AS x FROM …`, `SELECT * EXCLUDE (secret) RENAME (a AS x) FROM …`);
- one cast on a column (`SELECT id::BIGINT, body FROM …`, `SELECT * REPLACE (id::BIGINT AS id) FROM …`);
- a `REPLACE` with any other expression (`SELECT * REPLACE (upper(title) AS title) FROM …`): this column can be returned only when the index [stores](#include-columns) it, the others are read from the source;
- a `WHERE` / `ORDER BY` / `LIMIT` in the view body (the index then captures only the rows the view emits);
- a subquery in `FROM` that does only this too (`SELECT id, body FROM (SELECT * FROM … WHERE lang = 'en') AS docs`).

An indexed **expression** over source columns (`upper(body)`, `(json ->> 'b')`) goes in the index definition, over a plain view.

A body with **no fast-path leaf** — a SereneDB table, inline `VALUES`, a `UNION ALL`, a join — is a *generic* view: it indexes normally but supports only the non-materializing queries below. Over a SereneDB table, create the index on the table itself, or [`INCLUDE`](#include-columns) the columns you return to get a searchable snapshot of the view.

### Keeping a view on the fast path

Besides losing [materialization](#materializing-real-columns), a generic view's index is rebuilt in full on every [refresh](#refreshing-the-index) — each `REINDEX` and each `reindex_interval` tick, whether or not the source changed — even over files or Iceberg, which otherwise refresh incrementally. These make a view generic:

| In the view body | Write instead |
|---|---|
| An expression in the select list: `SELECT id, upper(body) AS body FROM …` | A plain view, with the expression in the index: `USING inverted((upper(body)) en)` |
| Several casts in a row or a `TRY_CAST`: `SELECT price::INT::TEXT AS price FROM …` | One plain cast per column: `SELECT price::TEXT AS price FROM …` |
| A qualified column: `SELECT t.id, t.body FROM … AS t` | Bare column names: `SELECT id, body FROM …` |
| A join, `UNION ALL` or inline `VALUES` | One table or one reader call per view |
| `COLUMNS(…)`, or the fields of a column: `SELECT nested.* FROM …` | The columns by name |
| A SereneDB table | An index on the table itself, or [`INCLUDE`](#include-columns) the columns you return |
| `GROUP BY`, `HAVING`, `DISTINCT`, `QUALIFY`, `SAMPLE` or a `WITH` clause | A plain view; aggregate or deduplicate in the query |
| A reader over a list of files: `read_parquet(['a.parquet', 'b.parquet'])` | One glob: `read_parquet('data/*.parquet')` |

Two constructs keep the fast path but turn every refresh that finds a change into a full rebuild: a `LIMIT` in the view body, and a reader's `union_by_name` option. With a subquery in the `WHERE` clause or in a `REPLACE` every refresh is a full rebuild, because the tables it reads can have changed too.

A view that reads a directory of several files by the path of the directory can't be indexed: name the files with a glob, `read_markdown('docs/*.md')` instead of `read_markdown('docs')`.

### Referencing the source

Names in a view body are looked up once, when the view is created, along the `search_path` of the session that creates it. The view stays with what it found: it means the same for every session that queries it, and it follows a table or a server that gets another name. A table of a foreign server is found by the server and the path of the table there, so a table that is renamed in its own database is missing for the view.

A query that the index answers alone makes no request to an Iceberg catalog. One that reads [columns the index doesn't store](#materializing-real-columns) asks the catalog for the state of the table, unless the server has the option `max_staleness` and what SereneDB knows of the table is not older than that.

- **Iceberg** — attach the REST catalog with [`CREATE SERVER … FOREIGN DATA WRAPPER iceberg_fdw`](../reference/sql/statements/create-server.md) and name the table by its path, `server.namespace.table`:

  ```sql
  CREATE SERVER lake FOREIGN DATA WRAPPER iceberg_fdw OPTIONS (
      warehouse '⟨warehouse⟩',
      uri '⟨https://your-rest-catalog/iceberg/v1/restcatalog⟩',
      authorization_type '⟨oauth2⟩', token '⟨...⟩',
      max_staleness '10 minutes');

  CREATE VIEW events_v AS SELECT id, body FROM lake.analytics.events;
  ```

  Prefer the catalog to `iceberg_scan('⟨path⟩')`. A metadata-file path pins the view to that one snapshot, so a refresh never sees newer commits; a table-directory path needs a `version-hint.text` file, which catalog-managed tables usually do not have. The catalog always knows the current snapshot, and every refresh loads it.
- **Parquet, CSV, JSON, Avro and text files** — give one path, and use a glob for a dataset that grows: a refresh then re-reads only the files that appeared, changed or disappeared.
- **Attached PostgreSQL and ClickHouse** — matches are re-fetched by key; see [the default key](./files-and-data-lakes.md#the-default-key) and when to [override it](./files-and-data-lakes.md#overriding-the-key-with-key_columns).

## What runs without materialization

These queries are answered **entirely from the index**, never touching the source — so they work on every view shape, including generic views:

- `COUNT(*)` / `COUNT(1)`, with or without a `@@` filter;
- full-text [`@@` filters](./full-text-search.md) and secondary scalar filters (`=`, `<`, `BETWEEN`, `IN`) that get pushed into the index scan;
- relevance scores — [`BM25`](./relevance.md), `TFIDF` — and the index `tableoid`;
- [`ts_offsets`](./full-text-search.md#highlighting);
- projections of the columns the index stores — [`INCLUDE`d](#include-columns), vector and source-coded geo columns — and aggregates over them; an indexed text, numeric or temporal column is returned from the index only when it is `INCLUDE`d as well, as `id` is in the setup above.

<SqlLogicTest id="search/views/count_no_materialization" />

<SqlLogicTest id="search/views/score_no_materialization" />

## Materializing real columns

Selecting a real source column that the index doesn't [store](#what-runs-without-materialization), an indexed text, numeric or temporal column too, **materializes** it: the index hands back the row identities for the matches, and SereneDB re-reads those columns from the source through the fast-path lookup. The column values are **not stored in the index** — they are fetched live at query time:

<SqlLogicTest id="search/views/materialize" />

Because the read is live, if a PostgreSQL or ClickHouse table under the view changed after the index was built, materialized values reflect the *current* source. A row is read back by the [row identity](#row-identity) the index stored: when the source no longer has a row with that identity, the row is left out of the result, never returned as `NULL`, while counts still include it. Edited content shows its new value. Counts and scores, by contrast, still reflect the frozen build-time snapshot.

The files under a view are read with the rights of the view's owner, as they are when the view itself is queried ([Server files and URLs](../operate/security/privileges.md#server-files-and-urls)).

A column the index uses keeps the type it had when the index was built or last refreshed, whatever type the source gives it since then: searches, filters and stored columns go on with that type.

A row of a file is found by its position or its byte offset in the file, so its columns can be read only from the file the index was built from. When the file was replaced since, the same position may hold another row, so a query with rows in it fails and asks for a [refresh](#refreshing-the-index). Here the last row of the file is removed after the index was built: the count still sees two matches, the query that reads the file fails, and after a `REINDEX` the removed row is gone:

<SqlLogicTest id="search/views/deleted_source_row" />

A query with rows in a deleted file fails too. Queries whose rows are all in other files keep working, and so do queries that return only stored columns, partition columns, `filename` and `file_row_number`, which are not read from the files. A local file that only grew, such as a log, is still read: its old rows are where they were, and the next refresh finds the new ones. A changed file is recognized by its size and its ETag, or without an ETag by its modification time: when a server sends neither of the two, a replaced file of the same size is read as it is, and so is a file whose ETag changed while [`unsafe_disable_etag_checks`](../reference/settings.md#debugging-and-unsafe-options) is on. A value of a `read_binary` file that cannot be decoded names its row by its byte offset ([Reading](../data/formats/postgres-binary.md#reading)).

An Iceberg table never changes its data files, so its rows are read as of the last refresh: a row deleted or updated since comes back as it was, for as long as the table keeps the data file. The columns are found in the data files by their field ids and not by their names, so an `ALTER TABLE` needs no refresh: a renamed, reordered or widened column is read from older data files too, and a data file that was written before a column was added gives `NULL` or the default of the column.

With `ORDER BY … LIMIT k`, `USING SAMPLE k ROWS`, or a `LIMIT k` that follows a search condition, a `WHERE` filter or an `OFFSET`, the index picks the `k` rows before their real columns are read, and only those rows are read from the source, for `k` up to [`late_materialization_lookup_max_rows`](../reference/settings.md#query-execution-and-the-optimizer) (2048 by default). The plan reads the source with a `LOOKUP_JOIN` whose right side is an `INDEX_SOURCE`, keyed by the row identity the index stores; its `Key` names that identity as the source does (`rowid`, `file_row_number`, the pair `file_index, file_row_number` for a glob, `file_offset`, `ctid`, or the key columns), or, when the query returns only columns the source provides and orders and filters by indexed columns, with the same `LOOKUP_JOIN` that reads the index ([Inspecting the query plan](./full-text-search.md#inspecting-the-query-plan)). A query can then return fewer than `k` rows when some of the picked rows were deleted from the source after the index was built; [refreshing the index](#refreshing-the-index) brings it back in line with the source.

Columns a file reader adds on its own materialize too, with the values the view gives them: a hive partition column (`hive_partitioning`) comes from the path of the row's file, `filename` is that path, and `file_row_number` is the position the reader reports for the row. Filters on these columns work like filters on any other materialized column.

## Generic views

A generic view (no fast-path source) still indexes and answers the non-materializing queries, with no extra options:

<SqlLogicTest id="search/views/generic_pk" />

Its index keeps no row identity, so only the columns it stores can be read back: `INCLUDE`d, vector and source-coded geo columns. Selecting any other column, even an indexed text, numeric or temporal one, raises an error:

<SqlLogicTest id="search/views/generic_error" />

## `INCLUDE` columns

`INCLUDE`d columns on a view are stored in the index's columnstore, so they are returned **without** materializing the source — the same as on a base table. Use `INCLUDE` for columns you frequently return but never search, to avoid the per-row source lookup. A query that returns only columns the index stores, counts and scores never touches the source at all: over a table of an Iceberg catalog it does not even [contact the catalog](#referencing-the-source), so its latency does not depend on the server's `max_staleness`.

## Refreshing the index

The postings are a snapshot; the source moves on. `REINDEX INDEX <name>` runs **one refresh pass**: it compares the current source state against what the index holds, applies the difference **incrementally** when the source supports it and falls back to a **full rebuild** when it does not, then publishes the result atomically — readers see either the previous complete state or the new one, never a partial index. (`REINDEX INDEX CONCURRENTLY` is accepted too: the pass never blocks readers either way.)

A pass always compares against the source's **current committed state** — for a catalog-attached Iceberg table it asks the catalog even when the server has the option `max_staleness`. That is what makes `REINDEX` a freshness barrier: when it returns, everything committed before it is searchable. It requires the `MAINTAIN` privilege on the view (the same class as `VACUUM`), and it reads the source with the rights of the view's owner, whoever runs it.

A pass reads the source in a transaction of its own, not the caller's. Inside an explicit transaction it still sees every commit made before it started, and it never sees the caller's own uncommitted writes to the source. The index itself must be committed: an index created in the same, still-open transaction cannot be refreshed yet.

Only one pass runs per index at a time. A `REINDEX` that finds another pass running — manual or [automatic](#automatic-refresh) — waits for it to finish and then runs its own pass against the source as it is at that moment. While it waits, `pg_stat_progress_create_index` shows it with `command = 'REINDEX'` and phase `waiting for running reindex`; it can be cancelled during the wait. If the source changes while a pass is running, the pass is repeated automatically.

<SqlLogicTest id="search/views/reindex_setup" />

Add a file behind the view's glob and refresh:

<SqlLogicTest id="search/views/reindex_manual" />

This is the building block of a full pipeline: rows land in a table any engine writes to, one `REINDEX` between load and query makes them searchable. The [Search over Iceberg cookbook](./recipes/indexing/iceberg.md) builds it from zero — catalog, index, freshness barrier, hybrid queries.

What a pass detects — and how much work it does — depends on the source:

| Source | What a pass detects | Work done |
| --- | --- | --- |
| **Iceberg table** | the diff between the indexed snapshot and the table's current one, including row-level deletes | **delta** — only the difference is indexed |
| **File glob** (Parquet/CSV/JSON/Avro, local or S3) | files that appeared, changed or disappeared | **delta** — unchanged files are not re-read |
| **One file** | whether the file changed | **full rebuild** if it did, otherwise the file is not read |
| **Everything else** (base tables, attached databases, generic views) | any change | **full rebuild** each pass |

A file is unchanged when its size and its ETag are the ones it was indexed with. Without an ETag its modification time decides, and for a local file its device and inode as well. A pass that cannot tell reads the file again: when a server sends neither an ETag nor a modification time, and when a file without an ETag was indexed less than 10 seconds after it was modified, since a file written twice in that time can keep its modification time. A pass asks the store for these values even when [`enable_http_metadata_cache`](../reference/settings.md#other) or [`validate_external_file_cache`](../reference/settings.md#other) lets queries do without asking.

The caveats:

- If an Iceberg table's indexed snapshot has left the table's history (rollback, snapshot expiration), the pass falls back to a full rebuild — no sequence comparison can see deletes that were undone.
- If a column of an Iceberg table was dropped and another one was added under the same name, the pass falls back to a full rebuild: the older data files have no values for the new column.
- An index that cannot re-derive row identity takes the rebuild road regardless of source: one built `WITH (store_pk = 'none')`, or over a view whose body caps rows with `LIMIT`.

The view has the [columns it was created with](../reference/sql/statements/create-view.md#change-the-tables-behind-a-view), whatever the source gets later. When the source has lost one of them, the pass fails with `column "<column>" of relation "<source>" does not exist`, and the index goes on serving its last published state. Bring the column back, or drop the view with `CASCADE` and create it and the index again without the column.

`sdb_reindex_runs()` returns the most recent passes over indexes on views, in the order they finished: up to [`sdb_reindex_history_size`](../reference/settings.md#logging-metrics-and-profiling) of them for all indexes together, 1024 by default. `trigger` is `job` for a `REINDEX` a job runs, such as the index's reindex job, and `manual` for any other. `action` is `rebuild`, `delta` or `up_to_date`; `files_added`, `files_changed` and `files_removed` count the source files the pass found added, changed and removed, and `files_rescanned` how many of the changed files it read again. A pass that failed or was rolled back has none of these, but its reason in `error`. A pass is listed once its transaction has ended. The passes are kept in memory, so a restart empties the list. A second `REINDEX` right after the first finds nothing to do:

<SqlLogicTest id="search/views/reindex_up_to_date" />

### Automatic refresh

The `reindex_interval` index option (milliseconds, `0` = off) runs the same pass periodically. It is shorthand for a [job](../reference/sql/statements/create-job.md): a non-zero value creates a job named after the index with an `AFTER <interval>` schedule, so a pass starts that long after the previous one finished. Without the option, `CREATE INDEX` takes the session's [`reindex_interval`](../reference/settings.md#search-and-indexing) setting, `0` by default. Retune it live with `ALTER INDEX ... SET`, where `0` drops the job. `ALTER INDEX ... RESET (reindex_interval)` applies the session setting again, so it drops the job only while that setting is `0`:

<SqlLogicTest id="search/views/reindex_interval" />

The job appears in `sdb_jobs()` with its run counters and last error, and the usual job statements apply to it: `ALTER JOB ... SUSPEND` pauses the refresh, and `EXECUTE JOB` runs one pass right away. The interval lives only in the job, so the index's `reloptions` do not list it. The job is owned by the index, the way a sequence is owned by a column: it is dropped together with the index, and `DROP JOB` drops it alone, which turns the refresh off and keeps the index, as `ALTER INDEX ... SET (reindex_interval = 0)` does. Its body is `REINDEX INDEX <schema>.<index>`, and renaming the index or a schema it is in rewrites the body, so the job keeps working. The job keeps its name, though: after `ALTER INDEX ... RENAME`, `sdb_jobs()`, `ALTER JOB` and `EXECUTE JOB` know it by the old one. Creating the job, at `CREATE INDEX` or at the `ALTER INDEX ... SET` that turns the refresh on, fails if a job with the same name already exists in the schema.

<SqlLogicTest id="search/views/reindex_interval_job" />

The job is persisted with the index, so the refresh survives server restarts. A failed pass (source unreachable, empty glob) leaves the index serving its last published state and is recorded as the job's last error; the next pass retries. The pass runs in its own session, which starts with the settings that [`ALTER ROLE ... SET`](../reference/sql/statements/alter-role.md) stores for the job's owner and [`ALTER DATABASE ... SET`](../operate/configure.md#defaults-for-roles-and-databases) for the database — store the options the source needs there, or for the whole server with `SET GLOBAL`. A `statement_timeout` or a `default_transaction_read_only` among them does not stop a pass. A manual `REINDEX` uses the calling session's settings. The job's [owner](../reference/sql/statements/create-job.md#security) is the owner of the indexed view, who has the `MAINTAIN` privilege `REINDEX` needs: `ALTER VIEW ... OWNER TO` passes the job to the new owner together with the index.

## Snapshot and isolation

Between refreshes a view-backed index is a **static snapshot**: its postings are captured at `CREATE INDEX` (or the last refresh) and do not track source changes live, unlike an index on a table, which changes in the same transactions as its table. A reader transaction keeps a consistent view of the index even if the underlying view is dropped concurrently.

## See also

- [Indexing External Data](./files-and-data-lakes.md) — Parquet/CSV/JSON on disk or S3, and attached PostgreSQL/ClickHouse; the real payoff of an index over a view
- [Inverted Index](./index.md) — creating an index · [Full-Text Search](./full-text-search.md)
- [CREATE INDEX … USING inverted](../reference/sql/statements/create-index.md)
