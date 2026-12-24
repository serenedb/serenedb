---
redirect_from:
    - /docs/sql/statements/alter_table
title: ALTER TABLE
description: "Use ALTER TABLE to add or drop columns, change a column's type or default, and add or drop constraints. Rename a table or move it to another schema."
split: headings
sidebar_position: 2
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './alter-table.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";


The `ALTER TABLE` statement changes the schema of an existing table in the catalog.

<!--

## Examples

<SqlLogicTest id="reference/sql/statements/alter-table/example_001" />

Add a new column with name `k` to the table `integers`, it will be filled with the default value `NULL`:

<SqlLogicTest id="reference/sql/statements/alter-table/example_002" />

Add a new column with name `l` to the table integers, it will be filled with the default value 10:

<SqlLogicTest id="reference/sql/statements/alter-table/example_003" />

Drop the column `k` from the table integers:

<SqlLogicTest id="reference/sql/statements/alter-table/example_004" />

Change the type of the column `i` to the type `VARCHAR` using a standard cast:

<SqlLogicTest id="reference/sql/statements/alter-table/example_005" />

Change the type of the column `i` to the type `VARCHAR`, using the specified expression to convert the data for each row:

<SqlLogicTest id="reference/sql/statements/alter-table/example_006" />

Set the default value of a column:

<SqlLogicTest id="reference/sql/statements/alter-table/example_007" />

Drop the default value of a column:

<SqlLogicTest id="reference/sql/statements/alter-table/example_008" />

Make a column not nullable:

<SqlLogicTest id="reference/sql/statements/alter-table/example_009" />

Drop the not-`NULL` constraint:

<SqlLogicTest id="reference/sql/statements/alter-table/example_010" />

Rename a table:

<SqlLogicTest id="reference/sql/statements/alter-table/example_011" />

Rename a column of a table:

<SqlLogicTest id="reference/sql/statements/alter-table/example_012" />

Add a primary key to a column of a table:

<SqlLogicTest id="reference/sql/statements/alter-table/example_013" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

-->

## `RENAME TABLE`

<SqlLogicTest id="reference/sql/statements/alter-table/example_014" />

The `RENAME TO` clause renames an entire table, changing its name in the schema. Indexes follow the rename. Views, functions, foreign keys and trigger bodies that refer to the table follow the new name, qualified with the table's schema where the new name alone would find another relation first, and the table's own triggers keep firing on it.

<DocCallout type="tip">
    `ALTER TABLE` changes the schema of an existing table.
</DocCallout>

<!--
All the changes made by `ALTER TABLE` fully respect the transactional semantics, i.e., they will not be visible to other transactions until committed, and can be fully reverted through a rollback.
-->

## `SET SCHEMA`

<SqlLogicTest id="reference/sql/statements/alter-table/example_038" />

The `SET SCHEMA` clause moves a table into another schema, keeping its rows, together with its indexes, its triggers and the sequences it owns, such as those of its `SERIAL` columns. `ALTER TABLE ... SET SCHEMA` also moves a view or a sequence; given an index, it fails with `cannot change schema of index`. The target schema must exist, must not be a system schema such as `pg_catalog`, and must not already hold a relation of that name, and moving a table needs the `CREATE` privilege on the target schema. Moving a table into the schema it is already in changes nothing. Views, functions, column defaults, foreign keys and trigger bodies that refer to the moved table, view or sequence follow it into the new schema. A table whose `CHECK` constraint, `DEFAULT` or generated column calls a function of its own schema by its name alone can't be moved: the statement fails with `Cannot move table "<table>" to schema "<schema>": its expressions call function "<name>", which would resolve to a different function there`. The same holds for a sequence of the table's schema that the table doesn't own, named by its name alone as in `nextval('order_ids')`: the statement fails with `Cannot move table "<table>" to schema "<schema>": its expressions use sequence "<name>", which would resolve to a different sequence there`. [`ALTER VIEW`](./alter-view.md) and [`ALTER SEQUENCE`](./create-sequence.md#moving-a-sequence) move views and sequences, and [`ALTER TYPE`](./create-type.md), [`ALTER FUNCTION`](./create-macro.md#moving-to-another-schema) and [`ALTER TEXT SEARCH DICTIONARY`](./create-text-search-dictionary/index.md) move types, functions and dictionaries; a sequence that a table owns moves only with its table, and an index always stays in its table's schema.

## `RENAME COLUMN`

To rename a column of a table, use the `RENAME` or `RENAME COLUMN` clauses:

<SqlLogicTest id="sql/statements/alter_table/rename_column/example_015" />

<SqlLogicTest id="sql/statements/alter_table/rename_column_short/example_016" />

The `RENAME [COLUMN]` clause renames a single column within a table. Constraints and indexes that use the column are updated automatically. Views, table functions and triggers that read the column follow the new name, and so does a trigger's `UPDATE OF` list. A rename that a dependent can't follow unambiguously, such as one of a column that a `NATURAL` or `USING` join merges, fails with `cannot rename column ⟨name⟩ of table ⟨table⟩ because other objects depend on it` and names the dependent.

## `ADD COLUMN`

To add a column of a table, use the `ADD` or `ADD COLUMN` clauses.

E.g., to add a new column with name `k` to the table `integers`, it will be filled with the default value `NULL`:

<SqlLogicTest id="reference/sql/statements/alter-table/example_017" />

Or:

<SqlLogicTest id="reference/sql/statements/alter-table/example_018" />

Add a new column with name `l` to the table integers, it will be filled with the default value 10:

<SqlLogicTest id="reference/sql/statements/alter-table/example_019" />

The `ADD [COLUMN]` clause can be used to add a new column of a specified type to a table. The new column will be filled with the specified default value, or `NULL` if none is specified. Besides `DEFAULT`, the new column can declare `UNIQUE` or `PRIMARY KEY`, and the constraint is enforced from the start. A `PRIMARY KEY` is also checked against the rows already in the table, which all get the default value: adding `id INT DEFAULT 5 PRIMARY KEY` to a table of two rows fails because the key contains duplicates. An inline `CHECK` constraint and a named constraint (`CONSTRAINT ⟨name⟩ UNIQUE`) are not supported; add them with [`ADD CONSTRAINT`](#add-constraint), and `NOT NULL` with `ALTER COLUMN ... SET NOT NULL`, in a separate `ALTER TABLE` step.

A [serial column](../types/index.md#general-purpose-data-types) gets a sequence of its own, every row already in the table gets a number from it, and new rows continue from there:

<SqlLogicTest id="reference/sql/statements/alter-table/add_column_serial" />

With `IF NOT EXISTS`, adding a serial column that already exists changes nothing and creates no sequence. A serial column can declare `PRIMARY KEY` or `UNIQUE` in the same statement, also on a table that already has rows.

## `DROP COLUMN`

To drop a column of a table, use the `DROP` or `DROP COLUMN` clause:

E.g., to drop the column `k` from the table `integers`:

<SqlLogicTest id="reference/sql/statements/alter-table/example_020" />

Or:

<SqlLogicTest id="reference/sql/statements/alter-table/example_021" />

The `DROP [COLUMN]` clause can be used to remove a column from a table. As in PostgreSQL, every index created with `CREATE INDEX` that uses the column (as a key, in an indexed expression or in its `WHERE` predicate) is dropped along with it, and so are the `CHECK` and `FOREIGN KEY` constraints of the table that use it (see [Schema changes on an indexed table](../../../search/visibility-and-maintenance.md#schema-changes-on-an-indexed-table)). A column of a `PRIMARY KEY` or `UNIQUE` constraint cannot be removed: the statement fails with `Cannot drop column ⟨name⟩ because there is a PRIMARY KEY constraint that depends on it`, or `UNIQUE` for a unique constraint; drop the constraint first with [`DROP CONSTRAINT`](#drop-constraint). A column of the table's [sort key](./create-table.md#sort-keys) cannot be removed: the statement fails with `cannot drop column "<column>" because it is part of the sort key of relation "<table>"`. A column that a view, a table function or a trigger reads, a trigger's `UPDATE OF` list included, can't be dropped: the statement fails with `cannot drop column ⟨name⟩ of table ⟨table⟩ because other objects depend on it` and lists them, and `DROP COLUMN ... CASCADE` drops those dependents too. The sequences the column [owns](./create-sequence.md#parameters), such as the one of a `SERIAL` column, are dropped along with it. When the default of another column calls `nextval` on one of them, the statement fails with the same error, and `CASCADE` drops that default too.

## `[SET [DATA]] TYPE`

Change the type of the column `i` to the type `VARCHAR` using a standard cast:

<SqlLogicTest id="reference/sql/statements/alter-table/example_022" />

<DocCallout type="pin">
Instead of `ALTER ⟨column_name⟩ TYPE ⟨type⟩`, you can also use the equivalent `ALTER ⟨column_name⟩ SET TYPE ⟨type⟩` and the `ALTER ⟨column_name⟩ SET DATA TYPE ⟨type⟩` clauses.
</DocCallout>

Change the type of the column `i` to the type `VARCHAR`, using the specified expression to convert the data for each row:

<SqlLogicTest id="reference/sql/statements/alter-table/example_023" />

The `[SET [DATA]] TYPE` clause changes the type of a column in a table. Any data present in the column is converted according to the provided expression in the `USING` clause, or, if the `USING` clause is absent, cast to the new data type. Note that a column can only have its type changed if no index and no `CHECK`, `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint uses it, and it is not part of the table's [sort key](./create-table.md#sort-keys).

### Handling Structs

There are two options to change the sub-schema of a [`STRUCT`](../types/struct-and-row.md)-typed column.

#### `ALTER TABLE` with `struct_insert`

You can add fields to a `STRUCT` column with `ALTER TABLE`: give the new struct type in the `TYPE` clause and use `struct_insert` in the `USING` clause to transform the existing values. For example:

<SqlLogicTest id="sql/statements/alter_table/struct_insert/example_024" />

#### `ALTER TABLE` with `ADD COLUMN` / `DROP COLUMN` / `RENAME COLUMN`

SereneDB `ALTER TABLE` supports the [`ADD COLUMN`, `DROP COLUMN` and `RENAME COLUMN` clauses](../types/struct-and-row.md#updating-the-schema) to update the sub-schema of a `STRUCT`.

## `SET` / `DROP DEFAULT`

The `SET DEFAULT` clause changes the default value of a column:

<SqlLogicTest id="reference/sql/statements/alter-table/example_025" />

The `DROP DEFAULT` clause removes the default value of a column, resetting it to `NULL`:

<SqlLogicTest id="reference/sql/statements/alter-table/example_026" />

## `ADD PRIMARY KEY`

The `ADD PRIMARY KEY` clause promotes one or more existing columns to the table's primary key. The chosen columns are made implicitly `NOT NULL`, and the constraint is enforced from that point on:

<SqlLogicTest id="reference/sql/statements/alter-table/example_027" />

A primary key can also span multiple columns:

<SqlLogicTest id="reference/sql/statements/alter-table/example_028" />

The statement fails if the table already has a primary key (`table "⟨name⟩" can have only one primary key`), or if the existing rows would violate the new constraint: duplicates fail with `could not create unique index "⟨name⟩_pkey"`, and `NULL` values with `column "⟨column⟩" of relation "⟨name⟩" contains null values`. A table with indexes takes a primary key like any other.

## `SET` / `RESET` (Table Options)

`SET (option = value, …)` changes the background maintenance options of a table, and `RESET (option, …)` returns them to the current session defaults. These options can be changed: `compaction_interval`, `compaction_max_segments`, `compaction_max_segments_bytes` and `compaction_floor_segment_bytes` (see [Background compaction](../../../search/visibility-and-maintenance.md#background-compaction)). A change reaches the table's background tasks at once and is undone if its transaction rolls back. `row_group_size`, `block_size`, `segment_memory_max` and `optimize_top_k` are fixed at [`CREATE TABLE`](./create-table.md#table-options): setting or resetting one fails with `option "⟨name⟩" cannot be changed with ALTER TABLE`. `pg_class.reloptions` lists the options whose values differ from the defaults.

<SqlLogicTest id="reference/sql/statements/alter-table/example_036" />

An option that doesn't exist is an error:

<SqlLogicTest id="reference/sql/statements/alter-table/example_029" />

<SqlLogicTest id="reference/sql/statements/alter-table/example_030" />

A statement that sets or resets several options fails as a whole when one of them doesn't exist:

<SqlLogicTest id="reference/sql/statements/alter-table/example_031" />

`SET TABLESPACE`, on a table or an index, is not supported and fails with `SET TABLESPACE is not supported`.

## `DROP CONSTRAINT`

The `DROP CONSTRAINT` clause removes a named constraint from a table, a `CHECK`, `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint alike:

<SqlLogicTest id="reference/sql/statements/alter-table/example_034" />

A `PRIMARY KEY` or `UNIQUE` constraint that a foreign key references can't be dropped: the statement fails with `cannot drop constraint ⟨name⟩ on table ⟨table⟩ because other objects depend on it`. `DROP CONSTRAINT ... CASCADE` drops the referencing foreign keys too. `RENAME CONSTRAINT` renames a constraint.

## `ADD CONSTRAINT`

The `ADD CONSTRAINT` clause adds a `CHECK`, `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint to an existing table:

<SqlLogicTest id="reference/sql/statements/alter-table/example_035" />

The rows already in the table are checked against the new constraint: a duplicate key fails the statement with `could not create unique index "⟨name⟩"`, and a foreign key value missing from the referenced table with the error an `INSERT` of that row would raise.

## `ALTER COLUMN ... SET COMPRESSION`

`SET COMPRESSION codec`, optionally with `(compression_level = N)`, changes the codec a column is written with, as `USING COMPRESSION` sets it in `CREATE TABLE`; `SET COMPRESSION DEFAULT` returns the column to automatic selection. The same codecs and levels are accepted as at creation (see [Columnstore Storage & Compression](../../../data/compression.md#choosing-a-codec)): the codec has to store the column's type, and only a codec that has levels takes one. A generated column takes a codec only when it is `STORED`.

<SqlLogicTest id="reference/sql/statements/alter-table/example_039" />

The change applies to the segments written after it and is undone if its transaction rolls back; an older segment keeps its codec until a compaction includes it, which rewrites the column with the named codec and level. A codec that an inverted index names for the column through `INCLUDE` keeps precedence while that index exists.

## `ENABLE` / `DISABLE TRIGGER`

`DISABLE TRIGGER name` stops a trigger of the table from firing, and `ENABLE TRIGGER name` lets it fire again. With `ALL` or `USER` instead of a name the change applies to every trigger of the table. Like in PostgreSQL, a trigger can also be enabled for a [replication role](../../settings.md): `ENABLE REPLICA TRIGGER` makes it fire only in sessions where `session_replication_role` is `replica`, such as the apply worker of a [subscription](./create-subscription.md), and `ENABLE ALWAYS TRIGGER` makes it fire in every session. A plain `ENABLE TRIGGER` trigger fires when the role is `origin` (the default) or `local`. `pg_trigger.tgenabled` shows the state as `O`, `D`, `R` or `A`. The change is transactional.

<SqlLogicTest id="reference/sql/statements/alter-table/example_037" />

Foreign keys are not triggers in SereneDB, so `DISABLE TRIGGER ALL` does not turn off foreign key checks; a session with `session_replication_role` set to `replica` skips them.

## Rewrites and concurrent changes

Renaming the table or a column, `ALTER COLUMN SET DEFAULT` / `DROP DEFAULT`, `DROP NOT NULL`, `DROP CONSTRAINT` and `RENAME CONSTRAINT` of a `CHECK` or `NOT NULL` constraint, and `COMMENT ON COLUMN` change only the table's definition.

`ADD COLUMN` without a default, or with `DEFAULT NULL`, gives the existing rows `NULL`. With any other default, the existing rows get the default, evaluated per row, and the statement rewrites the table. A generated column can't be added.

`DROP COLUMN` drops the indexes on the column and the `CHECK` and `FOREIGN KEY` constraints that use it. A column of a `PRIMARY KEY` or `UNIQUE` constraint or of the sort key can't be dropped.

`ALTER COLUMN TYPE` rewrites the table, converting each value with the `USING` expression, or with a cast when there is none. It is refused for a column of a `PRIMARY KEY`, `UNIQUE` or `FOREIGN KEY` constraint or of the sort key, a column an index covers, a column a `CHECK` constraint or a generated column uses, and a generated column. If the column is `NOT NULL`, every converted value must be non-`NULL`.

Every row written is checked against the `NOT NULL` and `CHECK` constraints. `SET NOT NULL` and adding a `CHECK` constraint fail if a row of the table violates the new constraint.

`ADD COLUMN`, `DROP COLUMN`, `ALTER COLUMN TYPE`, `SET NOT NULL`, adding a `CHECK`, `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint and dropping a `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint don't wait for the other transactions that wrote to the table; they wait only for a commit of the table that is already under way. The other transactions go on writing meanwhile, with these limits:

- A row that lacks a column of the table can't be committed. While an `ADD COLUMN` or `ALTER COLUMN TYPE` is uncommitted, and in transactions whose snapshot predates its commit, `INSERT` and `UPDATE` of the table fail with `could not serialize access due to concurrent update of "<name>"` (SQLSTATE `40001`), at the latest at `COMMIT`; retry the transaction. `DELETE` and `TRUNCATE` go on.
- `SET NOT NULL` and a `CHECK` constraint stop no writer: whichever transaction commits second checks the rows. The `ALTER TABLE` or its `COMMIT` fails when a row that another transaction committed violates the constraint, and the `COMMIT` of a transaction whose rows violate a constraint that was committed first fails with the error an `INSERT` of such a row gets (SQLSTATE `23502` or `23514`).
- A `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint is checked against the rows of other transactions in the same way (SQLSTATE `23505` or `23503`). A transaction whose rows were already written to disk before the constraint existed, as a large `INSERT` does, fails at `COMMIT` with SQLSTATE `40001`, as it does for [an index](./create-index.md#concurrent-changes).

An `ALTER TABLE` of columns, constraints or options holds the table until its transaction ends, like a change of its indexes; see [Concurrent changes](./create-index.md#concurrent-changes). An `ALTER TABLE` that rewrites the table waits for the compactions of the segments it rewrites and holds off others the way `CREATE INDEX` does.
