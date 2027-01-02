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

The `RENAME TO` clause renames an entire table, changing its name in the schema. Its indexes and triggers stay with it, and the views, functions, foreign keys and triggers that use the table follow it. Only a [macro](./create-macro.md#text-of-a-macro), and a function or procedure whose body is a string, keep the name they were written with, because their text is read in each call.

<DocCallout type="tip">
    `ALTER TABLE` changes the schema of an existing table.
</DocCallout>

## Several actions in one statement

One `ALTER TABLE` takes several actions, separated by commas. They take effect together, and the rows of the table are rewritten once at most:

<SqlLogicTest id="reference/sql/statements/alter-table/several_actions" />

As in PostgreSQL, the order of the list doesn't matter: columns, constraints and defaults are dropped first, then types change, then columns are added, and the constraints and defaults of the list are set last. `RENAME`, `SET SCHEMA` and `OWNER TO` are statements of their own.

`ALTER TABLE` needs ownership of the table. Renaming it, and adding a primary key, a unique constraint or a `SERIAL` column, also needs the `CREATE` privilege on its schema, because the index or the sequence gets a name there.

<!--
All the changes made by `ALTER TABLE` fully respect the transactional semantics, i.e., they will not be visible to other transactions until committed, and can be fully reverted through a rollback.
-->

## `SET SCHEMA`

<SqlLogicTest id="reference/sql/statements/alter-table/example_038" />

The `SET SCHEMA` clause moves a table into another schema, keeping its rows, together with its indexes, its triggers and the sequences it owns, such as those of its `SERIAL` columns. `ALTER TABLE ... SET SCHEMA` also moves a view or a sequence; given an index, it fails with `cannot change schema of index`. The target schema must exist, must not be a system schema such as `pg_catalog`, and must not already hold a relation of that name, and moving a table needs the `CREATE` privilege on the target schema. Moving a table into the schema it is already in changes nothing. Views, functions with a `RETURN` or `BEGIN ATOMIC` body, column defaults, foreign keys and triggers that use the moved table, view or sequence follow it into the new schema. The `CHECK` constraints, defaults and generated columns of a moved table keep calling the functions and sequences that they called before, in whatever schema those are. [`ALTER VIEW`](./alter-view.md) and [`ALTER SEQUENCE`](./create-sequence.md#moving-a-sequence) move views and sequences, and [`ALTER TYPE`](./create-type.md), [`ALTER FUNCTION`](./create-macro.md#moving-to-another-schema) and [`ALTER TEXT SEARCH DICTIONARY`](./create-text-search-dictionary/index.md) move types, functions and dictionaries; a sequence that a table owns moves only with its table, and an index always stays in its table's schema.

## `RENAME COLUMN`

To rename a column of a table, use the `RENAME` or `RENAME COLUMN` clauses:

<SqlLogicTest id="sql/statements/alter_table/rename_column/example_015" />

<SqlLogicTest id="sql/statements/alter_table/rename_column_short/example_016" />

The `RENAME [COLUMN]` clause renames a single column within a table. Constraints, indexes, views, triggers and functions with a `RETURN` or `BEGIN ATOMIC` body that use the column follow it, and so does a trigger's `UPDATE OF` list. The columns of a view keep their own names.

The row type of the table changes with its columns, and the functions, views and types that use it follow. Only stored rows of the type stand in the way. While a column of another table has the type, no column of the table can be renamed, added, dropped or changed in its type, and the statement fails with `cannot alter table "⟨table⟩" because column "⟨other table⟩.⟨column⟩" uses its row type`. A view or function whose query converts a value to the row type can stop the statement too, and the error names it. Temporary tables of other sessions and session variables don't stand in the way: a row that they hold keeps the fields that the table had, and a cast to the row type matches the fields by name.

## `ADD COLUMN`

To add a column of a table, use the `ADD` or `ADD COLUMN` clauses.

E.g., to add a new column with name `k` to the table `integers`, it will be filled with the default value `NULL`:

<SqlLogicTest id="reference/sql/statements/alter-table/example_017" />

Or:

<SqlLogicTest id="reference/sql/statements/alter-table/example_018" />

Add a new column with name `l` to the table integers, it will be filled with the default value 10:

<SqlLogicTest id="reference/sql/statements/alter-table/example_019" />

The `ADD [COLUMN]` clause can be used to add a new column of a specified type to a table. The new column will be filled with the specified default value, or `NULL` if none is specified. Besides `DEFAULT`, the new column can declare the constraints that a column takes in [`CREATE TABLE`](./create-table.md), with or without a name: `NOT NULL`, `CHECK`, `UNIQUE`, `PRIMARY KEY` and `REFERENCES`. They are checked against the rows already in the table too, which all get the default value: adding `id INT DEFAULT 5 PRIMARY KEY` to a table of two rows fails because the key contains duplicates, and `n INT NOT NULL` without a default because the rows get `NULL`.

A [serial column](../types/index.md#general-purpose-data-types) gets a sequence of its own, every row already in the table gets a number from it, and new rows continue from there:

<SqlLogicTest id="reference/sql/statements/alter-table/add_column_serial" />

With `IF NOT EXISTS`, adding a column that already exists changes nothing, whatever else the column declares: a notice says so, and no sequence or constraint is created. A serial column can declare `PRIMARY KEY` or `UNIQUE` in the same statement, also on a table that already has rows.

## `DROP COLUMN`

To drop a column of a table, use the `DROP` or `DROP COLUMN` clause:

E.g., to drop the column `k` from the table `integers`:

<SqlLogicTest id="reference/sql/statements/alter-table/example_020" />

Or:

<SqlLogicTest id="reference/sql/statements/alter-table/example_021" />

The `DROP [COLUMN]` clause can be used to remove a column from a table. As in PostgreSQL, every index created with `CREATE INDEX` that uses the column (as a key, in an indexed expression or in its `WHERE` predicate) is dropped along with it, and so are the `CHECK`, `UNIQUE`, `PRIMARY KEY` and `FOREIGN KEY` constraints of the table that use it (see [Schema changes on an indexed table](../../../search/visibility-and-maintenance.md#schema-changes-on-an-indexed-table)). A column of the table's [sort key](./create-table.md#sort-keys) cannot be removed: the statement fails with `cannot drop column "<column>" because it is part of the sort key of relation "<table>"`. A column that a view, a function with a `RETURN` or `BEGIN ATOMIC` body, a generated column or a trigger reads, a trigger's `UPDATE OF` list included, or a column of a key that a foreign key of another table references can't be dropped: the statement fails with `cannot drop column ⟨name⟩ of table ⟨table⟩ because other objects depend on it` and lists them, and `DROP COLUMN ... CASCADE` drops those dependents too. The sequences the column [owns](./create-sequence.md#parameters), such as the one of a `SERIAL` column, are dropped along with it. When the default of another column calls `nextval` on one of them, the statement fails with the same error, and `CASCADE` drops that default too.

## `[SET [DATA]] TYPE`

Change the type of the column `i` to the type `VARCHAR` using a standard cast:

<SqlLogicTest id="reference/sql/statements/alter-table/example_022" />

<DocCallout type="pin">
Instead of `ALTER ⟨column_name⟩ TYPE ⟨type⟩`, you can also use the equivalent `ALTER ⟨column_name⟩ SET TYPE ⟨type⟩` and the `ALTER ⟨column_name⟩ SET DATA TYPE ⟨type⟩` clauses.
</DocCallout>

Change the type of the column `i` to the type `VARCHAR`, using the specified expression to convert the data for each row:

<SqlLogicTest id="reference/sql/statements/alter-table/example_023" />

The `[SET [DATA]] TYPE` clause changes the type of a column in a table. Any data present in the column is converted according to the provided expression in the `USING` clause, or, if the `USING` clause is absent, cast to the new data type.

The indexes and constraints that use the column are converted with it, the foreign keys of other tables that reference it included, and hold for the converted values: a conversion that makes two values of a `UNIQUE` column equal, or that gives a value its `CHECK` constraint refuses, fails. The default of the column is cast to the new type too. When it can't be, the statement fails with `default for column "⟨name⟩" cannot be cast automatically to type ⟨type⟩`: drop the default in the same statement and set the one that fits. An index that uses the column has to work with its new type, else the statement fails and names the index.

Views, triggers and functions with a `RETURN` or `BEGIN ATOMIC` body that use the column have to work with its new type too. When they do, the [columns of the view](./create-view.md#change-the-tables-behind-a-view) get the new types. Else the statement fails with an error such as `cannot alter table "orders" because view open_orders does not fit it any more`, and nothing changes. A [search index](../../../search/views.md) on a view stores the values of the view's columns, so the type of a column that it holds can't change. PostgreSQL refuses a new type for every column that a view uses.

The type of a generated column, of a column that a generated column reads and of a column of the table's [sort key](./create-table.md#sort-keys) can't be changed.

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

## Identity columns

These forms change the [identity](./create-table.md#identity-columns) of a column:

| Form | Effect |
| :--- | :----- |
| `ALTER COLUMN c ADD GENERATED ⟨ALWAYS or BY DEFAULT⟩ AS IDENTITY [(options)]` | Makes the column an identity column. It has to be `NOT NULL` and without a default. The rows that are there keep their values, so start the sequence behind them with `START WITH`. |
| `ALTER COLUMN c SET GENERATED ⟨ALWAYS or BY DEFAULT⟩` | Changes who gives the values. |
| `ALTER COLUMN c SET ⟨option⟩` | Changes one option of the sequence, such as `SET INCREMENT BY 10` or `SET MAXVALUE 1000`, as [`ALTER SEQUENCE`](./create-sequence.md#changing-a-sequence) does. |
| `ALTER COLUMN c RESTART [WITH value]` | Lets the sequence go on at its start value or at `value`. |
| `ALTER COLUMN c DROP IDENTITY [IF EXISTS]` | Makes it an ordinary column again and drops the sequence. |

<SqlLogicTest id="reference/sql/statements/alter-table/identity" />

## `ADD PRIMARY KEY`

The `ADD PRIMARY KEY` clause promotes one or more existing columns to the table's primary key. The chosen columns are made implicitly `NOT NULL`, and the constraint is enforced from that point on:

<SqlLogicTest id="reference/sql/statements/alter-table/example_027" />

A primary key can also span multiple columns:

<SqlLogicTest id="reference/sql/statements/alter-table/example_028" />

The statement fails if the table already has a primary key (`multiple primary keys for table "⟨name⟩" are not allowed`), or if the existing rows would violate the new constraint: duplicates fail with `could not create unique index "⟨name⟩_pkey"`, and `NULL` values with `column "⟨column⟩" of relation "⟨name⟩" contains null values`. A table with indexes takes a primary key like any other.

## `SET` / `RESET` (Table Options)

`SET (option = value, …)` changes the compression and the background maintenance options of a table, and `RESET (option, …)` returns them to their defaults. These options can be changed: `compression`, `compaction_interval`, `compaction_max_segments`, `compaction_max_segments_bytes` and `compaction_floor_segment_bytes` (see [Background compaction](../../../search/visibility-and-maintenance.md#background-compaction)). A change is undone if its transaction rolls back. `row_group_size`, `segment_memory_max` and `optimize_top_k` are fixed at [`CREATE TABLE`](./create-table.md#table-options): setting or resetting one fails with `option "⟨name⟩" cannot be changed with ALTER TABLE`. `pg_class.reloptions` lists the options that the table was given.

<SqlLogicTest id="reference/sql/statements/alter-table/example_036" />

A change of a `compaction_*` option reaches the table's background tasks at once. A change of `compression` applies to the rows written afterwards, and to the others once a background compaction merges their segment with another one or `VACUUM (COMPACT_TABLE)` stores it anew; see [Changing it](../../../data/compression.md#changing-it).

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

`NOT VALID` after a `CHECK` or `FOREIGN KEY` constraint leaves the rows that are in the table alone and holds for the rows written from then on. An `UPDATE` of an older row has to satisfy the `CHECK`; the foreign key only when it changes the key. `VALIDATE CONSTRAINT` checks the others later:

<SqlLogicTest id="reference/sql/statements/alter-table/not_valid" />

## `ALTER CONSTRAINT`

The `ALTER CONSTRAINT` clause changes when a foreign key is [checked](../constraints.md#deferred-checking):

<SqlLogicTest id="reference/sql/statements/alter-table/alter_constraint" />

It takes `DEFERRABLE`, `NOT DEFERRABLE`, `INITIALLY DEFERRED` and `INITIALLY IMMEDIATE`. As in PostgreSQL, other constraints can't be changed: drop them and add them again.

## `ALTER COLUMN ... SET COMPRESSION`

`SET COMPRESSION compact` stores a column in less disk space, for more CPU time to write and read it, as `USING COMPRESSION compact` does in `CREATE TABLE`. `SET COMPRESSION DEFAULT` returns the column to the `compression` of its table. Any other name fails with `invalid compression method "⟨name⟩"`. The column can have any type; a generated column has to be `STORED`, and a field of a struct can't be changed apart from its column.

<SqlLogicTest id="reference/sql/statements/alter-table/example_039" />

The change applies to the segments written after it and is undone if its transaction rolls back; an older segment stays as it is until a background compaction merges it with another one or `VACUUM (COMPACT_TABLE)` stores it anew. A column that an inverted index `INCLUDE`s with `compression = 'compact'` is stored compactly while that index exists, whatever the column says. See [Columnstore Storage & Compression](../../../data/compression.md) for when `compact` pays.

## `ENABLE` / `DISABLE TRIGGER`

`DISABLE TRIGGER name` stops a trigger of the table from firing, and `ENABLE TRIGGER name` lets it fire again. With `ALL` or `USER` instead of a name the change applies to every trigger of the table. Like in PostgreSQL, a trigger can also be enabled for a [replication role](../../settings.md): `ENABLE REPLICA TRIGGER` makes it fire only in sessions where `session_replication_role` is `replica`, such as the apply worker of a [subscription](./create-subscription.md), and `ENABLE ALWAYS TRIGGER` makes it fire in every session. A plain `ENABLE TRIGGER` trigger fires when the role is `origin` (the default) or `local`. `pg_trigger.tgenabled` shows the state as `O`, `D`, `R` or `A`. The change is transactional.

<SqlLogicTest id="reference/sql/statements/alter-table/example_037" />

Foreign keys are not triggers in SereneDB, so `DISABLE TRIGGER ALL` does not turn off foreign key checks; a session with `session_replication_role` set to `replica` skips them.

## Rewrites and concurrent changes

Renaming the table or a column, `ALTER COLUMN SET DEFAULT` / `DROP DEFAULT`, `DROP NOT NULL`, `DROP CONSTRAINT` and `RENAME CONSTRAINT` of a `CHECK` or `NOT NULL` constraint, and `COMMENT ON COLUMN` change only the table's definition.

`ADD COLUMN` without a default, or with `DEFAULT NULL`, gives the existing rows `NULL`. With any other default, the existing rows get the default, evaluated per row, and the statement rewrites the table. A generated column can't be added.

`DROP COLUMN` drops the indexes on the column and the constraints that use it. A column of the sort key can't be dropped.

`ALTER COLUMN TYPE` rewrites the table and the indexes on the column, converting each value with the `USING` expression, or with a cast when there is none. When a foreign key of another table references the column, that table is rewritten too. If the column is `NOT NULL`, every converted value must be non-`NULL`.

Every row written is checked against the `NOT NULL` and `CHECK` constraints. `SET NOT NULL` and adding a `CHECK` constraint fail if a row of the table violates the new constraint.

`ADD COLUMN`, `DROP COLUMN`, `ALTER COLUMN TYPE`, `SET NOT NULL`, adding a `CHECK`, `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint and dropping a `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint don't wait for the other transactions that wrote to the table; they wait only for a commit of the table that is already under way. The other transactions go on writing meanwhile, with these limits:

- A row that lacks a column of the table can't be committed. While an `ADD COLUMN` or `ALTER COLUMN TYPE` is uncommitted, and in transactions whose snapshot predates its commit, `INSERT` and `UPDATE` of the table fail with `could not serialize access due to concurrent update of "<name>"` (SQLSTATE `40001`), at the latest at `COMMIT`; retry the transaction. `DELETE` and `TRUNCATE` go on.
- `SET NOT NULL` and a `CHECK` constraint stop no writer: whichever transaction commits second checks the rows. The `ALTER TABLE` or its `COMMIT` fails when a row that another transaction committed violates the constraint, and the `COMMIT` of a transaction whose rows violate a constraint that was committed first fails with the error an `INSERT` of such a row gets (SQLSTATE `23502` or `23514`).
- A `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint is checked against the rows of other transactions in the same way (SQLSTATE `23505` or `23503`). A transaction whose rows were already written to disk before the constraint existed, as a large `INSERT` does, fails at `COMMIT` with SQLSTATE `40001`, as it does for [an index](./create-index.md#concurrent-changes).

These forms and `SET COMPRESSION` hold the table until their transaction ends, like a change of its indexes; see [Concurrent changes](./create-index.md#concurrent-changes). An `ALTER TABLE` that rewrites the table waits for the compactions of the segments it rewrites and holds off others the way `CREATE INDEX` does.
