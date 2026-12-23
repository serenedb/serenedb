---
redirect_from:
    - /docs/sql/statements/create_table
title: CREATE TABLE
description: "Create a table with CREATE TABLE and define its columns, keys and constraints. Build one from a query with CREATE TABLE AS, or make a temporary table."
split: headings
sidebar_position: 20
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-table.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CREATE TABLE` statement creates a table in the catalog.

## Examples

Create a table with two integer columns (`i` and `j`):

<SqlLogicTest id="reference/sql/statements/create-table/example_001" />

Create a table with a primary key:

<SqlLogicTest id="reference/sql/statements/create-table/example_002" />

Create a table with a composite primary key:

<SqlLogicTest id="reference/sql/statements/create-table/example_003" />

Create a table with various different types, constraints and default values:

<SqlLogicTest id="reference/sql/statements/create-table/example_004" />

Create table with `CREATE TABLE ... AS SELECT` (CTAS):

<SqlLogicTest id="reference/sql/statements/create-table/example_005" />

Create a table from a CSV file (automatically detecting column names and types):

<SqlLogicTest id="reference/sql/statements/create-table/example_006" />

We can use the `FROM`-first syntax to omit `SELECT *`:

<SqlLogicTest id="reference/sql/statements/create-table/example_007" />

Copy the schema of `t2` to `t1`:

<SqlLogicTest id="reference/sql/statements/create-table/example_008" />

Note that only the column names and types are copied to `t1`, other pieces of information (indexes, constraints, default values, etc.) are not copied.

## Temporary Tables

Temporary tables are session scoped, meaning that only the specific connection that created them can access them and once the connection to SereneDB is closed they will be automatically dropped.

They can be created using the `CREATE TEMP TABLE` or the `CREATE TEMPORARY TABLE` statement (see diagram below) and are part of the `pg_temp` schema. While discouraged, their names can overlap with the names of the regular database tables. In these cases, temporary tables take priority in name resolution and full qualification is required to refer to a regular table, e.g., `public.t1`.

Temporary tables reside in memory. Rows written when `memory_limit` leaves no room for them go to the directory that `temp_directory` names.

A temporary table can have [inverted indexes](./create-index.md). They are kept in memory with the table, are visible only to the session, and are dropped with the table. What a temporary table writes out of its newest rows is packed so that queries read it as fast as a table on a local disk; [`VACUUM (PACK_TABLE)`](./vacuum.md#packing-in-memory-tables--pack_table) packs what was written when memory was short. The text search dictionaries of its indexes come from the session's database, and dropping a dictionary that such an index uses makes queries on the index and changes to the table's rows fail until the index is dropped. Neither a temporary table nor its indexes can be placed in a [tablespace](./create-tablespace.md).

Create a temporary table from a CSV file (automatically detecting column names and types):

<SqlLogicTest id="reference/sql/statements/create-table/example_009" />

The `temp_directory` [setting](../../settings.md) names the directory for rows of temporary tables and intermediate results of queries that do not fit in memory. By default it is `temp` in the server directory. To use another directory, set it:

<SqlLogicTest id="reference/sql/statements/create-table/example_010" />

## `CREATE OR REPLACE`

The `CREATE OR REPLACE` syntax allows a new table to be created or for an existing table to be overwritten by the new table. This is shorthand for dropping the existing table and then creating the new one.

Create a table with two integer columns (i and j) even if t1 already exists:

<SqlLogicTest id="reference/sql/statements/create-table/example_011" />

## `IF NOT EXISTS`

The `IF NOT EXISTS` syntax will only proceed with the creation of the table if it does not already exist. If the table already exists, no action will be taken and the existing table will remain in the database.

Create a table with two integer columns (`i` and `j`) only if `t1` does not exist yet:

<SqlLogicTest id="reference/sql/statements/create-table/example_012" />

## `CREATE TABLE ... AS SELECT` (CTAS)

SereneDB supports the `CREATE TABLE ... AS SELECT` syntax, also known as “CTAS”:

<SqlLogicTest id="reference/sql/statements/create-table/example_013" />

This syntax can be used in combination with the [CSV reader](../../../data/formats/csv.md), the shorthand to read directly from CSV files without specifying a function, the [`FROM`-first syntax](../select/joins.md), and HTTP(S) support, yielding concise SQL commands such as the following:

<SqlLogicTest id="reference/sql/statements/create-table/example_014" />

The CTAS construct also works with the `OR REPLACE` modifier, yielding `CREATE OR REPLACE TABLE ... AS` statements:

<SqlLogicTest id="reference/sql/statements/create-table/example_015" />

### Copying the Schema

You can create a copy of the table's schema (column names and types only) as follows:

<SqlLogicTest id="reference/sql/statements/create-table/example_016" />

Or:

<SqlLogicTest id="reference/sql/statements/create-table/example_017" />

It is not possible to create tables using CTAS statements with constraints (primary keys, check constraints, etc.).

### Sharing the Source's Files {#sharing-files}

A CTAS that reads a whole table unchanged shares that table's files instead of copying its rows: it writes no rows, so it takes about as long for a large table as for a small one, on a local disk and on an object store alike. `EXPLAIN` shows such a statement as a single `CREATE_TABLE_AS` that names the source:

<SqlLogicTest id="reference/sql/statements/create-table/example_032" />

The new table shares the source's files when all of these hold:

- The query reads one table of the same database with `SELECT *`, `FROM` alone or a list of its columns, and every column the table stores appears exactly once, in any order and under any name, with its type unchanged. A subset of the columns, a column listed twice, a filter, an expression, a cast, `LIMIT`, `ORDER BY`, `TABLESAMPLE`, a join, an aggregate or a source with a virtual generated column copies the rows.
- Both tables are in the same tablespace, and neither is temporary.
- The new table's `row_group_size`, `block_size` and `optimize_top_k` equal the source's, no column of the source names a codec with `USING COMPRESSION`, and `force_compression` is `auto`.
- Both tables have the same [sort key](#sort-keys), or neither has one: the same columns in the same order, each with the same direction and NULL order. A CTAS doesn't take over the source's sort key: to share the files of a table that has one, repeat its `SORTED BY` in the statement.
- The transaction has not written to the source and did not create it.

Otherwise the statement copies the rows. The new table is the same either way: it holds the rows of the statement's snapshot, also in a `REPEATABLE READ` transaction after the source changed, gets no constraints or indexes, and has a sort key only if the statement declares one. Later writes to either table, `DROP TABLE` included, leave the other one as it is, and a `ROLLBACK` removes the new table without touching the source. In the transaction that creates the new table, `CREATE INDEX`, a new primary, unique or foreign key, or an `ALTER TABLE` that fills or converts a column writes the new table's rows into files of its own.

When the source holds rows in memory, or has deleted or updated rows in its segments, it writes those rows and rewrites those segments once, in the background right after the statement commits; the source and every table copied from that state of it use the result. Background compaction of the new table leaves the segments it shares alone, so copies never repeat the merges of their source, and `VACUUM (COMPACT_TABLE)` on the new table merges them into segments of its own. A shared file stays until no table uses it.

`pg_relation_size()`, `pg_total_relation_size()` and `pg_database_size()` count a shared file in every table that uses it, while `pg_tablespace_size()` counts it once, as the space the files take. A `CHECKPOINT` stores what tables share once, so copies add little to it.

## Tablespace

`TABLESPACE name` puts the files of a table and of its indexes in a [tablespace](./create-tablespace.md): after `WITH (...)` and `ON COMMIT`, or before `AS` in a CTAS. Without it, a table goes to the tablespace `default_tablespace` names, else to its database's.

## Table Options

`CREATE TABLE ... WITH (option = value, ...)` sets how the table stores and maintains its rows and the [inverted indexes](../../../search/index.md) on it:

| Option | Default | Description |
| :--- | :--- | :--- |
| `compaction_interval` | `1000` | Background compaction interval in milliseconds; `0` disables it |
| `compaction_max_segments` | `10` | Segments merged by one background compaction |
| `compaction_max_segments_bytes` | `5368709120` (5 GB) | Size budget of one background compaction |
| `compaction_floor_segment_bytes` | `2097152` (2 MB) | Segments smaller than this count as equal-sized when choosing what to merge |
| `segment_memory_max` | `268435456` (256 MB) | Committed rows, deletes and in-place updates the table holds in memory before writing them to disk; below 4 GiB |
| `row_group_size` | `122880` | Rows in a row group of the table's columns; a multiple of 2048 |
| `block_size` | `262144` | Sets the size of the segments the table's text columns are compressed in, about twice this many bytes; a power of two from 16384 to 262144 |
| `optimize_top_k` | — | Scorer expression enabling top-K (WAND) pruning, e.g. `'bm25(1.2, 0.75)'` |

The settings of the same names give the defaults of a new table, and the `default_block_size` setting that of `block_size`; `row_group_size` and `block_size` take the database's `ROW_GROUP_SIZE` and `BLOCK_SIZE` first (see [`CREATE DATABASE`](./create-database.md#storage-options)). The four `compaction_*` options can be changed later with [`ALTER TABLE ... SET` and `RESET`](./alter-table.md#set--reset-table-options); the others are fixed when the table is created. Any other option fails with `unrecognized parameter "<name>"`. See [Maintenance](../../../search/visibility-and-maintenance.md) for what the options trade.

## Key Lookups

A filter that compares a single-column `PRIMARY KEY`, `UNIQUE` or `FOREIGN KEY` column with a value (`=`) or a list of values (`IN`) reads only the matching rows, whatever the column's type, instead of scanning the table. `EXPLAIN` shows it as an `Index Filter` on the column.

## Check Constraints

A `CHECK` constraint is an expression that must be satisfied by the values of every row in the table.

<SqlLogicTest id="reference/sql/statements/create-table/example_018" />


<SqlLogicTest id="reference/sql/statements/create-table/example_019" />


<SqlLogicTest id="reference/sql/statements/create-table/example_020" />


`CHECK` constraints can also be added as part of the `CONSTRAINTS` clause:

<SqlLogicTest id="reference/sql/statements/create-table/example_021" />


## Foreign Key Constraints

A `FOREIGN KEY` is a column (or set of columns) that references another table's primary key. Foreign keys check referential integrity, i.e., the referred primary key must exist in the other table upon insertion.

<SqlLogicTest id="reference/sql/statements/create-table/example_022" />

Example:

<SqlLogicTest id="reference/sql/statements/create-table/example_023" />


Foreign keys can be defined on composite primary keys:

<SqlLogicTest id="reference/sql/statements/create-table/example_024" />

Example:

<SqlLogicTest id="reference/sql/statements/create-table/example_025" />


A foreign key may reference either a `PRIMARY KEY` or a `UNIQUE` column of the referenced table:

<SqlLogicTest id="reference/sql/statements/create-table/example_026" />


### Limitations

Foreign keys have the following limitations.

Referential actions are not supported: a `FOREIGN KEY` cannot use `ON DELETE` or `ON UPDATE` with `CASCADE`, `SET NULL` or `SET DEFAULT`. `NO ACTION` and `RESTRICT` are accepted, and both refuse to delete or change a key that rows still reference.

<SqlLogicTest id="reference/sql/statements/create-table/example_030" />

## Generated Columns

The `[type] [GENERATED ALWAYS] AS (expr) [VIRTUAL|STORED]` syntax will create a generated column. The data in this kind of column is generated from its expression, which can reference other (regular or generated) columns of the table. Since they are produced by calculations, these columns cannot be inserted into directly.

SereneDB can infer the type of the generated column based on the expression's return type. This allows you to leave out the type when declaring a generated column. It is possible to explicitly set a type, but insertions into the referenced columns might fail if the type cannot be cast to the type of the generated column.

Generated columns come in two varieties: `VIRTUAL` and `STORED`. The data of virtual generated columns is not stored on disk, instead it is computed from the expression every time the column is referenced (through a select statement).

The data of stored generated columns is stored on disk and is computed every time the data of their dependencies change (through `INSERT`, `UPDATE`, `MERGE` or `COPY`).

Both `VIRTUAL` and `STORED` are accepted; `VIRTUAL` is the default when the last field is left blank.

The simplest syntax for a generated column:

The type is derived from the expression, and the variant defaults to `VIRTUAL`:

<SqlLogicTest id="reference/sql/statements/create-table/example_027" />

Fully specifying the same generated column for completeness:

<SqlLogicTest id="reference/sql/statements/create-table/example_028" />

A `STORED` generated column is also accepted; its value is likewise computed from the expression:

<SqlLogicTest id="reference/sql/statements/create-table/example_029" />

### Compatibility with PostgreSQL

SereneDB follows PostgreSQL's generated-column behavior in most respects: `VIRTUAL` is the default (as in PostgreSQL 18), a generated column cannot be written to directly or given a `DEFAULT`, its expression may not contain a subquery, and a generated column can be indexed — including in an [inverted index](../../../search/what-to-index.md).

Two expressions that PostgreSQL rejects are accepted by SereneDB:

-   the expression may **reference other generated columns**, not just regular columns of the same row;
-   the expression is **not required to be immutable** — volatile functions such as `random()` are accepted.

## Functions in Column Expressions

A user-defined function called in a `DEFAULT` value, a `CHECK` constraint or a generated column is looked up through the `search_path` of the statement that defines it, `CREATE TABLE` or `ALTER TABLE`. A function from a schema other than the table's own is kept with its schema: `CHECK (is_positive(v))` on a table in `public`, written while the function's schema `app` is on the `search_path`, is kept and shown as `CHECK (app.is_positive(v))`; a function from another database is kept with its database too, and so is a function of a nested schema, with its full schema path: `CHECK (n1.n2.is_positive(v))` is kept as `CHECK (<database>.n1.n2.is_positive(v))`. Writes, later `ALTER TABLE` statements of the table and a restart call that function whatever the session's `search_path` is. A built-in function or a function of the table's own schema stays the one the expression was written with: a temporary function or a function of a schema on the session's `search_path` with the same name doesn't replace it in writes, generated columns or indexes, and neither does a function with a built-in's name created later in the table's schema. A function of the table's schema named like a built-in is kept with its schema, since built-ins are looked up first. The `USING` expression of `ALTER COLUMN TYPE` and the `DEFAULT` of a field added to a struct column (`ADD COLUMN s.f ... DEFAULT ...`) are looked up the same way. A temporary function, such as one created with `CREATE TEMPORARY MACRO`, cannot be used in these expressions or in an index of a non-temporary table: the statement fails with `Cannot use temporary function "<name>" in a non-temporary relation`. A sequence named in `nextval`, `currval` or `setval`, also as `'<name>'::regclass`, is looked up the same way and kept with its schema when it isn't the one the table's schema holds: `DEFAULT nextval('ids')`, written while the sequence's schema `app` is on the `search_path`, is kept and shown as `nextval('app.ids')`. A temporary sequence can't be used in the expressions of a non-temporary table: the statement fails with `Cannot use temporary sequence "<name>" in a non-temporary relation`. A user-defined type named in such an expression, as in `DEFAULT 'a'::mood`, is not looked up through the `search_path`: it has to be in the table's schema or in `public`, or be written with its schema, as in `'a'::app.mood`; otherwise the statement fails with `Type with name mood does not exist!`. Column types are looked up through the `search_path` as usual.

## Sort Keys

A table can declare a sort key after the column list as `SORTED BY (column [ASC | DESC] [NULLS FIRST | NULLS LAST], ...)`:

<SqlLogicTest id="reference/sql/statements/create-table/example_031" />

-   Each key is a column of the table, listed in key order. A key that leaves out its direction or its NULL order gets the one an `ORDER BY` in the same session would use, from the `default_order` and `default_null_order` settings (see [`NULL` Order Modifier](../select/index.md#null-order-modifier)): ascending with NULLs last unless they are changed. The key keeps what it gets at `CREATE TABLE`; changing these settings later doesn't change it. The table's definition always shows both, as in `SORTED BY (service ASC NULLS LAST, ts DESC NULLS LAST)`.
-   Rows are stored on disk in key order: when the table writes its recent rows to disk, by itself or with `VACUUM (FLUSH_TABLE)`, when a large write stores its rows as segments of their own, and when segments are merged. The most recent rows, which the table still holds in memory, are in the order they were written. Rows with equal keys are stored in no particular order.
-   Rows close in key order are stored together, so key columns compress better, and a filter on a numeric, date or timestamp key column skips the groups of rows it cannot match (see [How `auto` chooses](../../../data/compression.md#how-auto-chooses)).
-   A [window function](../functions/window.md) that partitions and then orders by the first key columns is fastest when the table is a single segment, as after `VACUUM (COMPACT_TABLE)`, because its rows need no sorting: with `SORTED BY (service, ts)`, such a window is `OVER (PARTITION BY service ORDER BY ts)`.
-   A merge in key order takes at most 1024 segments: background compaction merges at most 1024 at a time. `VACUUM (COMPACT_TABLE)` still merges a table of more segments into one, in rounds: it splits the segments into groups of at most 1024, merges up to `threads` groups at once and then merges their results. Each round rewrites every row once; up to 1,048,576 segments take two rounds.
-   An `UPDATE` that sets a key column writes the changed rows anew, as an `INSERT` does, rather than updating them in place.
-   The key is set when the table is created, also by `CREATE TABLE ... AS SELECT`. `ALTER TABLE ... SET SORTED BY` and `RESET SORTED BY` are not supported. Renaming a key column keeps it in the key. A key column cannot be dropped or change its type: `ALTER TABLE ... DROP COLUMN` fails with `cannot drop column "<column>" because it is part of the sort key of relation "<table>"`, and `ALTER COLUMN ... TYPE` with `cannot alter column "<column>" because it is part of the sort key of relation "<table>"`.
-   A key is a stored column: an expression, a `COLLATE` clause or a generated column is rejected.
-   Text keys are stored in byte order, the order `ORDER BY` gives text with the `C`, `POSIX`, `binary` or `default` collation or with none. A text column declared with another collation is rejected as a key, and so is a text column without a collation while `default_collation` names another collation in the session that creates the table.
-   A column of type `VARIANT`, `INTERVAL`, `TIMETZ` or `BIT`, or a struct, list or array holding one, is rejected as a key, because `ORDER BY` orders these values by a normalized form rather than as stored; a `MAP` or `UNION` holding one is accepted.

## Partition Keys

The syntax below includes `PARTITIONED BY (...)`, which is not supported. `CREATE TABLE` rejects a definition that uses it, including `CREATE TABLE ... AS SELECT`.

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
