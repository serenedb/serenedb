---
redirect_from:
    - /docs/sql/statements/create_index
    - /docs/sql/statements/create_index/inverted
    - /docs/sql/indexes/art
title: CREATE INDEX
description: "Build, replace, rebuild and drop indexes with CREATE INDEX, CREATE OR REPLACE INDEX, REINDEX and DROP INDEX, and pick dictionaries and options."
sidebar_position: 11
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-index.diagram.js';
import InvertedRailroadSource from './create-index-inverted.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<a id="create-index"></a>

`CREATE INDEX` builds an index over one or more columns or expressions of a table. Every index is an [inverted index](../../../search/index.md), with or without `USING inverted`, which powers [full-text](../../../search/full-text-search.md), [vector](../../../search/vector-search.md) and [geospatial](../../../search/geospatial-search.md) search as well as equality and range lookups. For a conceptual guide with query examples, see [Inverted Index](../../../search/index.md).

## Examples

Build a unique index `films_id_idx` over the `id` column of `films`:

<SqlLogicTest id="reference/sql/statements/create-index/example_001" />

Build an index `s_idx` over `revenue`, which may hold the same value in several rows:

<SqlLogicTest id="reference/sql/statements/create-index/example_002" />

Without a name, the index is called after the table and its columns, here `films_title_idx`:

<SqlLogicTest id="reference/sql/statements/create-index/example_008" />

Skip the build when an index of that name exists:

<SqlLogicTest id="reference/sql/statements/create-index/example_003" />

Build an index `gy_idx` over two columns, `genre` and `year`:

<SqlLogicTest id="reference/sql/statements/create-index/example_004" />

Build an index over an expression, here the sum of the columns `j` and `k` of `integers`:

<SqlLogicTest id="reference/sql/statements/create-index/example_005" />

Create a dictionary, index two text columns with it, then query the index:

<SqlLogicTest id="search/index/example_001" />

Store an extra column alongside the index with `INCLUDE` so it can be returned without touching the base table:

<SqlLogicTest id="search/index/example_002" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

With `USING inverted`, the statement takes column dictionaries, `INCLUDE` columns and index options:

<RailroadDiagram source={InvertedRailroadSource} production="rrdiagram1" />

A `column_spec` is an indexed column with an optional analyzer ([dictionary](create-text-search-dictionary/index.md)), for vectors an `ivf` or `hnsw` configuration, or for shapes `geo`:

<RailroadDiagram source={InvertedRailroadSource} production="rrdiagram2" />

An `include_spec` is a stored-only column with an optional compression codec:

<RailroadDiagram source={InvertedRailroadSource} production="rrdiagram3" />

## Parameters

| Name         | Description |
| :----------- | :---------- |
| `CONCURRENTLY` | Accepted for compatibility with PostgreSQL and changes nothing: a build never blocks writes to the table, see [Concurrent changes](#concurrent-changes). Optional. |
| `UNIQUE`     | Rejects repeated values: the build fails with `could not create unique index "<name>"` when the table already holds a repeated key, and an `INSERT` or `UPDATE` that would repeat a key fails with `duplicate key value violates unique constraint "<name>"`. |
| `name`       | The name of the new index. Optional: the default is made of the table, the columns and `idx`, joined by `_`. |
| `table`      | The table the index is built on. |
| `column`     | A column of the table to index. |
| `expression` | An expression over one or more columns of the table, as in the example above; see [Column specification](#column-specification). It cannot use a temporary function, type or dictionary, unless the table or view is temporary too. |
| `predicate` | A `WHERE` condition that keeps only the matching rows in the index, see [Partial indexes](#partial-indexes). A constant predicate is evaluated when the index is created: one that holds leaves the index without a predicate, any other is stored as `false` or `NULL`. Optional. |
| `index type` | `inverted`, `btree`, `gist` or `spgist`, which all build an inverted index, see [Indexes](../../../search/inverted-index.md). `gist` and `spgist` take only [`GEOMETRY` and `GEOGRAPHY` columns](../../../search/geospatial-search.md#creating-a-geospatial-index). Any other name fails with `access method "<name>" does not exist`. Optional. |
| `option`     | An index option, written `name = value`; see [Index options](#index-options). A name that is not an index option fails with `unrecognized parameter "<name>"`. Optional. |

<a id="inverted-indexes"></a>

## Column specification

Each entry in the `USING inverted (...)` list is an **indexed column**.

- **Text and scalar columns** may name a [text search dictionary](create-text-search-dictionary/index.md) (the analyzer). With no dictionary the column is indexed verbatim — one token per value — giving exact, case-sensitive matching suitable for identifiers, tags and categories. Numeric, `UUID` and temporal columns are indexed for [exact and range](../../../search/full-text-search.md#range-queries) queries.
- **Vector columns** use `ivf (...)` or `hnsw (...)` to build an [IVF or HNSW](../../../search/vector-search.md) index. `metric` is required; the other options, among them the vector compression `quant`, are listed on the [Vector Search](../../../search/vector-search.md) page.
- **Shapes** — a `GEOMETRY` or `GEOGRAPHY` column is indexed for [geospatial search](../../../search/geospatial-search.md) by its name alone or as `geo`, with `geo (max_cells = 32)` to follow [long and uneven shapes](../../../search/geospatial-search.md#options) more closely. GeoJSON, WKT, WKB and coordinates are indexed as [an expression that makes shapes of them](../../../search/geospatial-search.md#indexing-geojson).
- **Expressions** — an entry may be a parenthesized expression over one or more columns, e.g. `(lower(name)) my_dict` or `(price * 110 / 100)`. The query must use the identical expression. Aggregates, window functions, subqueries, volatile functions (e.g. `random()`) and functions that read the clock, the session or the catalog (e.g. `now()`, `current_user`) are rejected.
- **JSON** — index a JSON extraction expression such as `(doc ->> 'host') my_dict`, optionally with a dictionary; this indexes exactly the sub-field you search. (See also the [`VARIANT`](../types/variant.md) type for storing typed payloads.)
- **Generated columns** — index a [generated column](create-table.md#generated-columns) the same as any other column (index the column itself, not its defining expression).
- **Array columns** — a `TEXT[]` / `VARCHAR[]` column is indexed element-by-element; a row matches if any element matches.
- **`INET` and `CIDR` columns** take no dictionary. The index answers `=`, `IN`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `<<=`, `>>=`, `<<`, `>>` and `&&`; see [Inet](../types/inet.md#indexing).

Columns of type `BIGNUM`, `INTERVAL`, `BIT`, `ENUM`, `MAP`, `UNION`, `VARIANT` or `STRUCT` (`ROW(...)`) cannot be indexed, and neither can arrays of these types, arrays of arrays or arrays of shapes; such a column fails with `Column '<name>' has unsupported type <type> and can not be indexed`. Without `USING inverted`, a `CREATE INDEX` on a table stores such a column in the index instead of failing, and `CREATE UNIQUE INDEX` enforces its uniqueness; the index's definition, as `pg_get_indexdef` and `EXPORT DATABASE` print it, gives such a column the operator class `plain ()`, which `USING inverted` accepts for a column of any type. `INCLUDE` stores values of every type. A column or expression takes at most one dictionary as an indexed key: listing it again without a dictionary or with `included()` is allowed, while listing it with a second dictionary, or with a dictionary next to its bare form, fails. For a guided treatment of these choices, see [What to Index](../../../search/what-to-index.md).

### Feature flags

A column takes the **feature flags** of its text search dictionary, which control what the index records; `CREATE INDEX` has no per-column flags, so columns that need different flags use different dictionaries. The flags are off by default; enable only what your queries need.

| Flag | Default | Enables |
| :--- | :--- | :--- |
| `frequency` | `false` | Term frequency — lets [relevance scoring](../../../search/relevance.md) rank by how often terms occur; without it every match of a term scores the same |
| `position` | `false` | Term positions — answer [phrase / proximity](../../../search/full-text-search.md#phrase-search) queries from the index alone; without them a phrase needs the column's text in the index ([phrases without positions](../../../search/full-text-search.md#phrases-without-positions)) |
| `offset` | `false` | Byte offsets — stored for [highlighting](../../../search/full-text-search.md#highlighting); without them `ts_offsets` recomputes them for each matching row |
| `norm` | `false` | The length-normalization factor used by some scorers |

They are set in the dictionary's `WITH` clause; see the [feature flags](create-text-search-dictionary/index.md#feature-flags) reference.

## `INCLUDE` columns

Columns in `INCLUDE (...)` are **stored but not indexed**: they cannot be searched, but a query that selects from the index can return them without a separate base-table lookup. A column listed both in `USING inverted (...)` and in `INCLUDE (...)` is searchable and stored, which lets [phrase queries](../../../search/full-text-search.md#phrases-without-positions) on it work without `position`; an indexed expression gets the same when it is listed a second time with `included()` to store its value, as in `USING inverted (id, (lower(body)) words, (lower(body)) included())`. Each may set a storage `compression` codec: `auto`, the default, or one of `uncompressed`, `rle`, `bitpacking`, `zstd`, `alp`, `alprd`, `roaring`, `delta`, `dict`, `delta_lz4`, `delta_zstd`, `rle_lz4`, `rle_zstd`, `dict_fsst`, `fsst`, `dict_lz4`, `dict_zstd` or `lz4`, and a `compression_level` for a codec that takes one, for example `INCLUDE (payload included (compression = 'alp'), body included (compression = 'dict_zstd', compression_level = 9))`. The codecs and the columnstore they write to are described in [Columnstore Storage & Compression](../../../data/compression.md).

Each may also set `distinct` to keep a count of the column's distinct values, which the query planner uses to estimate joins and equality filters on it: `'exact'` counts every value, `'sampled'` counts a sample of the values and extrapolates, at a fraction of the cost, and `'none'`, the default, keeps no count. A count on a `BOOLEAN` or `BIT` column does not improve plans, so setting one there raises a warning. A table's own columns get a distinct count without the option where their keys and indexes give one: a single-column primary key or unique constraint has as many values as rows, and a foreign key or an index without a tokenizing dictionary counts the distinct values it holds.

## Index options

The trailing `WITH (...)` clause sets index-level options.

| Option | Default | Description |
| :--- | :--- | :--- |
| `reindex_interval` | `0` | Interval in milliseconds of the background [refresh](../../../search/views.md#automatic-refresh); `0` disables it |
| `compaction_interval` | `1000` | Background compaction interval in milliseconds; `0` disables it |
| `compaction_max_segments` | `10` | Segments merged by one background compaction |
| `compaction_max_segments_bytes` | `5368709120` (5 GiB) | Size budget of one background compaction |
| `compaction_floor_segment_bytes` | `2097152` (2 MiB) | Segments smaller than this count as equal-sized when choosing what to merge |
| `segment_memory_max` | `268435456` (256 MiB) | Bytes a build or refresh fills before it starts a new segment |
| `segment_docs_max` | `0` | Rows a build or refresh writes to one segment before it starts a new one; `0` leaves it to `segment_memory_max` |
| `key_columns` | — | Row key of an attached PostgreSQL or ClickHouse table; see [Row identity](../../../search/views.md#row-identity) |
| `row_group_size` | `122880` | Row-group size for stored (`INCLUDE`d) columns and for norm columns; there is no separate norm setting. Must be a multiple of the vector size (2048). A scan claims one row group per worker, or a part of one whose values are [large](../../../analytics/performance/index.md#the-effect-of-row-groups-on-parallelism), so a smaller value spreads one segment over more threads at the cost of more per-unit setup |
| `optimize_top_k` | — | Scorer expression enabling top-K (WAND) pruning, e.g. `'bm25(1.2, 0.75)'` |

These options apply to an index over a view. Where a setting of the same name exists, it holds the default. `row_group_size`, `optimize_top_k` and `key_columns` are fixed at `CREATE INDEX`; `ALTER INDEX ... SET` and `RESET` change the others. An index on a table takes none of them but `key_columns`, which has no effect there. It has no storage or background tasks of its own: the table's options run compaction for every index on it, and the table keeps the score bounds that `optimize_top_k` prunes with. So `CREATE INDEX` rejects them on a table, with an error that names the option, such as `row_group_size is a table option`. Set them on the table instead; see [Background intervals](../../../search/visibility-and-maintenance.md#background-intervals).

## Tablespace

`TABLESPACE name`, after the `WITH (...)` options and before `WHERE`, puts the files of an index on a view in a [tablespace](create-tablespace.md): another local directory or an object store. Without it, the index goes to the tablespace `default_tablespace` names, else to its database's. An index on a table is stored with the table, so it takes no `TABLESPACE` clause.

## Partial indexes

A trailing `WHERE <predicate>` builds a **partial index** containing only the rows that satisfy the predicate:

```sql
CREATE INDEX recent_errors ON logs USING inverted(message log_dict)
  WHERE level = 'error';
```

The predicate is a boolean expression over the table's columns; a row whose predicate evaluates to `NULL` is treated as non-matching, as in PostgreSQL. Queries against the index only ever see matching rows: rows enter and leave it as DML moves them across the predicate boundary. On a table, the index's fields are kept for every row, so queries on the table itself use them whatever the predicate, and a query through the index checks the predicate as one of its filters. An indexed expression is therefore computed for every row, also for those the predicate leaves out: a row it fails for is refused, unlike in PostgreSQL. Index `(TRY_CAST(code AS INTEGER))` instead of `(code::INTEGER)` where `code` is a number only in the matching rows.

A partial `UNIQUE` index keeps the key unique among the matching rows only, for example among the accounts that are open. Rows that don't satisfy the predicate can repeat the key, and an `UPDATE` that makes a row satisfy it is checked like an `INSERT`:

<SqlLogicTest id="reference/sql/statements/create-index/partial_unique" />

[`INSERT ... ON CONFLICT`](insert.md#defining-a-conflict-target) names such an index with its predicate. A foreign key can't reference it. Its predicate can't convert to or from `reg*` types.

A constant predicate, one that reads no column and calls no function whose result can change (such as `now()`), is evaluated once by `CREATE INDEX`, the way a query's `WHERE` evaluates it. `WHERE 'true'` or `WHERE 1 + 1 = 2` builds an ordinary index, which `pg_indexes` shows without a `WHERE`; `WHERE 'f'` is stored as `WHERE false` and the index stays empty. A string that is not a boolean fails as in a query: `WHERE 'abc'` raises `Could not convert string 'abc' to BOOL`. This holds for plain indexes too.

## Indexing tables and views

`CREATE INDEX` needs ownership of the table or view and the `CREATE` privilege on its schema.

An inverted index can be built over a base table, a [temporary table](create-table.md#temporary-tables), whose index is kept in memory, or a view (including a view over `read_parquet`/`read_csv` on local disk or S3 and a temporary view). The rows of a view are read with the privileges of the view's owner, also by the `CREATE INDEX` itself. The index derives each row's identity automatically from the view's source; there is no `pk` option, and only attached external databases accept an explicit key through `key_columns` (see [Row identity](../../../search/views.md#row-identity)). The postings are a snapshot of the source, refreshed by `REINDEX INDEX` or the `reindex_interval` option (see [Refreshing the index](../../../search/views.md#refreshing-the-index)). See also [Indexing a table vs. a view](../../../search/index.md#indexing-a-table-or-a-view).

## Several indexes on a table column

A table can have several indexes on the same column or expression, each with its own text search dictionary. A query on the table itself (`FROM <table>`) answers a predicate on that column through the index created first, also after a restart. To search through another of them, query that index (`FROM <index>`).

<a id="replacing-an-index"></a>

## `CREATE OR REPLACE INDEX`

`CREATE OR REPLACE INDEX` builds the new index and drops the existing index of the same name, in one transaction. Until it commits, other connections keep using the old index; if the build fails or the transaction rolls back, the old index stays as it was. Both indexes exist until the commit, so the replace needs memory and disk space for both. The new index is defined only by the statement: the old index's options, predicate and comment are not carried over. The new index indexes every row of the table or view.

Replace an index with one on more columns:

<SqlLogicTest id="reference/sql/statements/create-index/example_007" />

Use it to give a column another dictionary, to give a vector column another quantization, or to add `INCLUDE` columns. Switch a column from verbatim matching to a lowercasing dictionary:

<SqlLogicTest id="reference/sql/statements/create-index/inverted_001" />

The replacement can be on another table than the index it replaces; it requires ownership of both tables. The name must belong to an index: if it belongs to a table, view or sequence, the statement fails with `"name" is not an index`. `OR REPLACE` and `IF NOT EXISTS` cannot be combined.

## Concurrent changes

The indexes of a table share its storage. A transaction holds the table until it commits or rolls back when it creates, replaces or drops an index of the table, adds or drops a column, a key or a foreign key, adds a `CHECK` constraint or `NOT NULL`, changes the type or the compression of a column, or drops the table. Meanwhile any such change from another transaction fails with `table "<name>" is being changed by another transaction` (SQLSTATE `40001`), and the detail of the error names the process that holds the table, as in [`pg_stat_activity`](../../system-catalogs/pg-catalog.md); retry it once the first transaction ends. Renames, defaults, options, `DROP NOT NULL`, dropping a `CHECK` constraint, `OWNER TO`, `SET SCHEMA`, `GRANT`, `REVOKE` and `COMMENT` don't hold the table: they work while another transaction builds an index, and of two that change the same object the first to commit wins. Reads and writes of the table are not affected, except by the `ALTER TABLE` forms that add a column or change its type (see [Rewrites and concurrent changes](alter-table.md#rewrites-and-concurrent-changes)), and one transaction can make any number of these changes.

Writes to a table never wait for an index change, and `CREATE INDEX` and `CREATE OR REPLACE INDEX` on a table don't wait for the other transactions that wrote to it; they wait only for a commit of the table that is already under way. Rows another transaction still holds in memory are indexed when it commits. A transaction whose rows were already written to disk before the index existed, as a large `INSERT` does, fails at `COMMIT` with `could not serialize access due to concurrent update` (SQLSTATE `40001`), and so can a transaction whose `UPDATE` changed a column of the new index before the index existed; retry it.

Other transactions write as if a `UNIQUE` index did not exist until it commits: `INSERT ... ON CONFLICT` doesn't take it as an arbiter, and their rows are not checked against it. Its `COMMIT` checks the rows other transactions committed meanwhile and fails with `could not create unique index "<name>"` (SQLSTATE `23505`) when one repeats a key. A transaction that commits after the index checks its rows against it and fails at `COMMIT` with `duplicate key value violates unique constraint "<name>"` (SQLSTATE `23505`) when one repeats a key.

`CREATE INDEX` and `CREATE OR REPLACE INDEX` on a table also wait for the compactions already merging segments that lack the index to finish. Until the statement returns, compaction, background or `VACUUM (COMPACT_TABLE)`, leaves the segments it still has to rebuild alone and merges only those that have the index, such as the segments written during it.

The build goes through the table's existing segments a group of [`search_backfill_group_bytes`](../../settings.md#search-and-indexing) (1 GiB by default) at a time, and needs extra disk of at most about twice one group while it runs.

The transaction that creates an index of a table can query with it as soon as `CREATE INDEX` returns; other transactions can once it commits. A `REPEATABLE READ` transaction whose snapshot predates writes of other transactions to the table keeps reading the table as of its snapshot, without the new index, until it commits: a query that needs the index, such as `@@` on the table's column, fails as it does on a table without the index, and a query of the index itself (`FROM <index_name>`) fails with `could not serialize access due to concurrent update`. When the index is `UNIQUE`, or another transaction writes to the table while the index is built, the next query of the table in this transaction fails with that error instead; retry the transaction.

An inverted index on a view has storage of its own, so transactions can create, replace or drop different indexes of the same view at the same time.

## `REINDEX`

```sql
REINDEX [ ( CONCURRENTLY | VERBOSE [, ...] ) ] { INDEX | TABLE | SCHEMA } [ CONCURRENTLY ] name
REINDEX [ ( CONCURRENTLY | VERBOSE [, ...] ) ] { DATABASE | SYSTEM } [ CONCURRENTLY ] [ name ]
```

`REINDEX INDEX` builds an index again, `REINDEX TABLE` every index of a table, and `REINDEX SCHEMA` and `REINDEX DATABASE` every index of the tables and views in a schema or in the current database. An index over a view takes what the view returns at that moment, see [Refreshing the index](../../../search/views.md#refreshing-the-index).

The indexes of a table always match its rows, so there the statement changes no result, and it is accepted for tools and scripts that run it. It reads and writes the segments of the table like a `CREATE INDEX` and takes the table [in the same way](#concurrent-changes). The index of a `PRIMARY KEY` or `UNIQUE` constraint needs no work, and for a table without any index the notice says `table "<name>" has no indexes to reindex`.

`VERBOSE` is accepted and prints nothing. `REINDEX SYSTEM` is accepted too: the system catalogs have no indexes to build.

`REINDEX` needs the `MAINTAIN` privilege on the table or view, or its ownership. For a schema or a database it needs the ownership of it, or membership in `pg_maintain`. `REINDEX INDEX` and `REINDEX TABLE` can run in a transaction block, except with `CONCURRENTLY`; the other forms can't.

<a id="examples-1"></a>
<a id="parameters-1"></a>
<a id="syntax-1"></a>

## `DROP INDEX`

`DROP INDEX` removes an index.

Drop the index `title_idx`:

<SqlLogicTest id="reference/sql/statements/create-index/example_006" />

| Name        | Description |
| :---------- | :---------- |
| `IF EXISTS` | Returns without an error when no index has the name. Without it, a missing index fails with `index "<name>" does not exist`. |
| `name`      | The name of the index to drop. |

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

## See also

- [Inverted Index](../../../search/index.md) — conceptual guide
- [CREATE TEXT SEARCH DICTIONARY](create-text-search-dictionary/index.md) — analyzer reference
- [A text search dictionary is an SQL expression](https://serenedb.com/blog/text-search-dictionary-expressions) — why a dictionary is an SQL expression and how its stages work as functions
- [Full-Text Search Functions](../functions/search/full-text.md)
