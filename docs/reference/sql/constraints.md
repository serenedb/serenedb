---
redirect_from:
    - /docs/sql/constraints
title: "SQL constraints: CHECK, NOT NULL and keys"
sidebar_label: Constraints
description: "Add CHECK and NOT NULL constraints to a table to reject invalid rows. Declare primary, unique and foreign keys, and defer unique checks to commit."
sidebar_position: 2
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './constraints.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

In SQL, constraints can be specified for tables. Constraints enforce certain properties over data that is inserted into a table. Constraints can be specified along with the schema of the table as part of the [`CREATE TABLE` statement](./statements/create-table.md). Constraints can also be added to an existing table with the [`ALTER TABLE` statement](./statements/alter-table.md): `ADD CONSTRAINT` for `CHECK`, `UNIQUE`, `PRIMARY KEY` and `FOREIGN KEY` constraints, and `ALTER COLUMN ... SET NOT NULL`.

<DocCallout type="attention">

`PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` constraints guarantee integrity and cost time on every load and update; most analytical tables are better off without them. See the [Performance Guide](../../analytics/performance/schema-and-indexes.md#constraints) for when to declare them.

</DocCallout>

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

## Check Constraint

Check constraints allow you to specify an arbitrary Boolean expression. Any columns that _do not_ satisfy this expression violate the constraint. For example, we could enforce that the `name` column does not contain spaces using the following `CHECK` constraint.

<SqlLogicTest id="reference/sql/constraints/example_001" />

## Not Null Constraint

A not-null constraint specifies that the column cannot contain any `NULL` values. By default, all columns in tables are nullable. Adding `NOT NULL` to a column definition enforces that a column cannot contain `NULL` values.

<SqlLogicTest id="reference/sql/constraints/example_002" />

[NULL values](./types/nulls.md#constraints) shows how `UNIQUE` and `CHECK` treat `NULL`.

## Primary Key and Unique Constraint

Primary key or unique constraints define a column, or set of columns, that are a unique identifier for a row in the table. The constraint enforces that the specified columns are _unique_ within a table, i.e., that at most one row contains the given values for the set of columns.

<SqlLogicTest id="reference/sql/constraints/example_003" />

<SqlLogicTest id="reference/sql/constraints/example_004" />

Primary key constraints and unique constraints are identical except for two points:

-   A table can only have one primary key constraint defined, but many unique constraints
-   A primary key constraint also enforces the keys to not be `NULL`.

<SqlLogicTest id="reference/sql/constraints/example_005" />

<SqlLogicTest id="reference/sql/constraints/example_006" />

You can also define a uniqueness constraint on multiple columns:

<SqlLogicTest id="reference/sql/constraints/example_007" />

### Deferred Checking

Every statement that changes a table checks its primary key, its unique constraints and its foreign keys. A constraint declared `DEFERRABLE INITIALLY DEFERRED` is checked when the transaction commits instead: in between, the transaction may hold duplicate keys, and the commit fails if any are left.

<SqlLogicTest id="reference/sql/constraints/example_009" />

With deferred foreign keys the rows of a transaction come in any order, so two tables can reference each other:

<SqlLogicTest id="reference/sql/constraints/deferred_foreign_key" />

| After the constraint | When it is checked |
| :--- | :--- |
| `NOT DEFERRABLE`, `INITIALLY IMMEDIATE` or nothing | By each statement |
| `DEFERRABLE`, also with `INITIALLY IMMEDIATE` | By each statement, unless [`SET CONSTRAINTS`](./statements/transactions.md#deferred-constraints) defers it for a transaction |
| `INITIALLY DEFERRED`, also with `DEFERRABLE` | By the commit, unless `SET CONSTRAINTS` makes it immediate for a transaction |

A foreign key can't reference a deferrable primary key or unique constraint, and `ON CONFLICT` can't use one. `NOT NULL` and `CHECK` constraints are always checked by each statement.

After `PRIMARY KEY` and `UNIQUE`, `DEFERRED` is short for `DEFERRABLE INITIALLY DEFERRED`, and `IMMEDIATE` says that the constraint is not deferrable.

The `constraint_check_mode` column of [`sdb_constraints()`](../system-catalogs/sdb-functions.md#sdb_constraints) shows how a constraint was declared, and `DEFAULT` when it says nothing about it:

<SqlLogicTest id="reference/sql/constraints/example_010" />

## Foreign Keys

Foreign keys define a column, or set of columns, that refer to a primary key or unique constraint from _another_ table. The constraint enforces that the key exists in the other table.

<SqlLogicTest id="reference/sql/constraints/example_008" />

Deleting or updating a row whose key is still referenced fails with `update or delete on table "⟨table⟩" violates foreign key constraint "⟨name⟩" on table "⟨referencing table⟩"`. Referential actions such as `ON DELETE CASCADE` are not supported; see [Foreign Key Constraints](./statements/create-table.md#foreign-key-constraints).
