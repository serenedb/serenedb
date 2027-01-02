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

They can be created using the `CREATE TEMP TABLE` or the `CREATE TEMPORARY TABLE` statement (see diagram below) and are part of the `pg_temp` schema. `LOCAL` before `TEMP` or `TEMPORARY` changes nothing, as in PostgreSQL. While discouraged, their names can overlap with the names of the regular database tables. In these cases, temporary tables take priority in name resolution and full qualification is required to refer to a regular table, e.g., `public.t1`.

Temporary tables reside in memory. Rows written when `memory_limit` leaves no room for them go to the directory that `temp_directory` names.

A temporary table can have [inverted indexes](./create-index.md). They are kept in memory with the table, are visible only to the session, and are dropped with the table. What a temporary table writes out of its newest rows is packed so that queries read it as fast as a table on a local disk; [`VACUUM (PACK_TABLE)`](./vacuum.md#packing-in-memory-tables--pack_table) packs what was written when memory was short. The text search dictionaries of its indexes can be temporary or not. When another session drops a dictionary that such an index uses, queries on the index and changes to the table's rows fail until the index is dropped. Neither a temporary table nor its indexes can be placed in a [tablespace](./create-tablespace.md).

Create a temporary table from a CSV file (automatically detecting column names and types):

<SqlLogicTest id="reference/sql/statements/create-table/example_009" />

`ON COMMIT` says what the end of a transaction does to the table:

| Clause | At the end of each transaction |
| :--- | :--- |
| `ON COMMIT PRESERVE ROWS` | Nothing. This is the default |
| `ON COMMIT DELETE ROWS` | The table loses its rows |
| `ON COMMIT DROP` | The table is dropped, with the views and other objects that depend on it |

A statement outside a transaction block is a transaction of its own, so there `ON COMMIT DROP` leaves no table behind. Load rows into a table that lives as long as the transaction, then merge them:

<SqlLogicTest id="reference/sql/statements/create-table/temporary_on_commit" />

In `CREATE TEMP TABLE ... AS`, the clause stands before `AS`. A table that keeps its rows can't have a foreign key to one with `ON COMMIT DELETE ROWS`: the transaction that writes to the referenced table fails when it commits.

The `temp_directory` [setting](../../settings.md) names the directory for rows of temporary tables and intermediate results of queries that do not fit in memory. By default it is `temp` in the server directory. To use another directory, set it:

<SqlLogicTest id="reference/sql/statements/create-table/example_010" />

## `CREATE OR REPLACE`

The `CREATE OR REPLACE` syntax allows a new table to be created or for an existing table to be overwritten by the new table. The rows, constraints, indexes and triggers of the existing table go, and the table has what the statement gives it. It keeps its owner and its grants, those on columns with the same name included. Views and functions that use the table keep working with the new one. When one of them doesn't fit the new columns, or a foreign key of another table references the table, the statement fails and changes nothing. A [macro](./create-macro.md#text-of-a-macro), and a function whose body is a string, are not checked: when they don't fit, their next call fails.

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

`SELECT ... INTO` is another spelling of the same: the name of the new table comes after the select list of the query, or of its first `SELECT` when there are several. `TEMP` or `TEMPORARY` before the name makes the table temporary, and `TABLE` can be left out:

<SqlLogicTest id="reference/sql/statements/create-table/select_into_001" />

When the query gives several columns the same name, the first keeps it and the others get the lowest number that no other column has: the second `id` of `CREATE TABLE t AS SELECT * FROM a JOIN b ON a.id = b.id` becomes `id_1`. A name that stands twice in a list of columns, as in `CREATE TABLE t (a, a) AS ...`, is an error.

### Copying the Schema

You can create a copy of the table's schema (column names and types only) as follows:

<SqlLogicTest id="reference/sql/statements/create-table/example_016" />

Or:

<SqlLogicTest id="reference/sql/statements/create-table/example_017" />

It is not possible to create tables using CTAS statements with constraints (primary keys, check constraints, etc.).

`LIKE` takes over the columns of another table or of a view, with their types and `NOT NULL` constraints. It stands among the columns and constraints of the new table, also several times:

<SqlLogicTest id="reference/sql/statements/create-table/like_001" />

`INCLUDING` copies more of the source. After `INCLUDING ALL`, `EXCLUDING` leaves something out:

| Option                              | What is copied                                                                                                  |
|-------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| `DEFAULTS`                          | Default values. A default that takes numbers from a sequence takes them from the same sequence as the source's. |
| `GENERATED`                         | The expressions of generated columns. Without it they are ordinary columns.                                     |
| `CONSTRAINTS`                       | `CHECK` constraints.                                                                                            |
| `INDEXES`                           | The primary key, unique constraints and indexes, with names that follow the new table's name.                   |
| `COMMENTS`                          | The comments on what is copied.                                                                                 |
| `COMPRESSION`                       | The compression method of the columns.                                                                          |
| `IDENTITY`                          | Identity columns, each with a sequence of its own and the options of the original one.                          |
| `STATISTICS`, `STORAGE`             | Nothing: they are accepted for PostgreSQL's statements.                                                         |
| `ALL`                               | All of these.                                                                                                   |

Rows, foreign keys, privileges, `SORTED BY` and the comment on the table itself are never copied. You need the `SELECT` privilege on the source.

## Tablespace

`TABLESPACE name` puts the files of a table and of its indexes in a [tablespace](./create-tablespace.md): after `WITH (...)` and `ON COMMIT`, or before `AS` in a CTAS. Without it, a table goes to the tablespace `default_tablespace` names, else to its database's.

## Table Options

`CREATE TABLE ... WITH (option = value, ...)` sets how the table stores and maintains its rows and the [inverted indexes](../../../search/index.md) on it:

| Option | Default | Description |
| :--- | :--- | :--- |
| `compaction_interval` | `1000` | Background compaction interval in milliseconds; `0` disables it |
| `compaction_max_segments` | `10` | Segments merged by one background compaction |
| `compaction_max_segments_bytes` | `5368709120` (5 GiB) | Size budget of one background compaction |
| `compaction_floor_segment_bytes` | `2097152` (2 MiB) | Segments smaller than this count as equal-sized when choosing what to merge |
| `segment_memory_max` | `268435456` (256 MiB) | Committed rows, deletes and in-place updates the table holds in memory before writing them to disk; below 4 GiB |
| `row_group_size` | `122880` | Rows in a row group of the table's columns; a multiple of 2048 |
| `block_size` | `262144` | Sets the size of the segments the table's text columns are compressed in, about twice this many bytes; a power of two from 16384 to 262144 |
| `optimize_top_k` | — | Scorer expression enabling top-K (WAND) pruning, e.g. `'bm25(1.2, 0.75)'` |

The settings of the same names give the defaults of a new table, and the `default_block_size` setting that of `block_size`; `row_group_size` and `block_size` take the database's `ROW_GROUP_SIZE` and `BLOCK_SIZE` first (see [`CREATE DATABASE`](./create-database.md#storage-options)). The four `compaction_*` options can be changed later with [`ALTER TABLE ... SET` and `RESET`](./alter-table.md#set--reset-table-options); the others are fixed when the table is created. Any other option fails with `unrecognized parameter "<name>"`. See [Maintenance](../../../search/visibility-and-maintenance.md) for what the options trade.

## Key Lookups

A filter that compares a single-column `PRIMARY KEY`, `UNIQUE` or `FOREIGN KEY` column with a value (`=`) or a list of values (`IN`) reads only the matching rows, whatever the column's type, instead of scanning the table. `EXPLAIN` shows it as an `Index Filter` on the column. The table is scanned if the column, or the key that a foreign key references, has a collation, and if neither type of a foreign key holds all values of the other, as with `BIGINT` and `DOUBLE`.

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

The two columns can have different types. Integers reference integers of another size, `REAL` and `DOUBLE PRECISION` each other, `DATE`, `TIMESTAMP` and `TIMESTAMPTZ` each other, and a `NUMERIC` one with other digits. Any other type must convert implicitly to the type of the key, as `INTEGER` does to `NUMERIC`. A value references the key that equals it, and a value that equals no key is refused, also when it's out of the range of the key's type:

<SqlLogicTest id="reference/sql/statements/create-table/foreign_key_types" />

Each statement checks the foreign keys of the rows it changes. With `DEFERRABLE INITIALLY DEFERRED` after it, a foreign key is checked when the transaction commits: see [Deferred Checking](../constraints.md#deferred-checking).

The referenced table can be the table itself or a table in another schema of the same database. A temporary table references only temporary tables, and any other table only tables that aren't temporary.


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

A statement that names a generated column can only give it `DEFAULT`, in `INSERT`, `UPDATE` and `MERGE` alike. A statement that writes rows without naming their columns can [leave the generated ones out](insert.md#fewer-values-than-columns): `INSERT INTO t SELECT ...` needs no column for them, and `COPY t TO` and `COPY t FROM` neither write nor expect them.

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
-   the expression of a `STORED` column is **not required to be immutable** — volatile functions such as `random()` are accepted.

## Identity Columns

A column declared as `GENERATED BY DEFAULT AS IDENTITY` gets a number from a sequence of its own when an `INSERT` gives it none. The column is of type `SMALLINT`, `INTEGER` or `BIGINT` and is `NOT NULL`:

<SqlLogicTest id="reference/sql/statements/create-table/identity" />

With `GENERATED ALWAYS AS IDENTITY`, an `INSERT` or `MERGE` that gives the column a value fails with `cannot insert a non-DEFAULT value into column "⟨name⟩"`, and an `UPDATE` can only set it to `DEFAULT`. `OVERRIDING SYSTEM VALUE`, before `VALUES` or `SELECT`, writes the given value nevertheless. `OVERRIDING USER VALUE` ignores the values given for identity columns and takes numbers from the sequence, for both kinds. `COPY FROM` writes the values of the file.

<SqlLogicTest id="reference/sql/statements/create-table/identity_always" />

The options of [`CREATE SEQUENCE`](./create-sequence.md) can follow in parentheses, except `AS` and `OWNED BY`. The sequence belongs to the column: it is dropped with it, and `DROP SEQUENCE` refuses it. [`ALTER TABLE`](./alter-table.md#identity-columns) adds, changes and removes an identity. A `SERIAL` column is similar, but its sequence is an ordinary default of the column.

## Functions in Column Expressions

The names in a `DEFAULT` value, a `CHECK` constraint and a generated column are looked up once, through the `search_path` of the session that runs the `CREATE TABLE` or `ALTER TABLE`: user-defined functions, types such as the one in `DEFAULT 'a'::mood`, and the sequences named in `nextval`, `currval` or `setval`, also as `'<name>'::regclass`. The same holds for the `USING` expression of `ALTER COLUMN TYPE`, the `DEFAULT` of a field added to a struct column (`ADD COLUMN s.f ... DEFAULT ...`) and the expressions of an index.

From then on the expression uses the objects that it found. Neither the `search_path` of a session that writes to the table nor its temporary objects matter, a function with the same name created later doesn't take the place of the one that was found, and a function, type or sequence that is renamed or moved to another schema is still the same one. The definition of the table shows each of them with its schema: `CHECK (is_positive(v))`, written while the function's schema `app` is on the `search_path`, is shown as `CHECK (app.is_positive(v))`, and `DEFAULT nextval('ids')` as `nextval('app.ids')`. An object of another database is shown with its database too.

A name that is computed, also by a cast to text as in `nextval('ids'::text)`, is looked up whenever the expression runs, and the table doesn't depend on the sequence.

A string in a `DEFAULT` has to be a value of the column's type, so `a INTEGER DEFAULT 'x'` fails at once. Any other expression is computed when a row needs it.

The expressions run in the table's database, as the role whose statement writes the row. `DEFAULT current_database()` gives the name of the table's database, also to a row that a session of another database writes, and `current_user` is the role that session uses, or the owner of the `SECURITY DEFINER` function that contains the statement. That role needs [`EXECUTE`](../../../operate/security/privileges.md#available-privileges) on the functions that the expressions call. A `USING` expression is not stored with the table and runs in the database of the session.

A table that uses a temporary function, type or sequence can only be temporary. `CREATE TABLE` without a schema in the table's name makes it so, with the notice `table "<name>" will be a temporary table`. With a schema, and when an `ALTER TABLE` or `CREATE INDEX` brings the temporary object to a table that isn't temporary, the statement fails.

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
-   A column of type `VARIANT`, `TIMETZ` or `BIT`, or a struct, list or array holding one, is rejected as a key, because `ORDER BY` orders these values by a normalized form rather than as stored. A `MAP` or `UNION` holding one is accepted, and an `ORDER BY` of that column still sorts.

## Partition Keys

The syntax below includes `PARTITIONED BY (...)`, which is not supported. `CREATE TABLE` rejects a definition that uses it, including `CREATE TABLE ... AS SELECT`.

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
