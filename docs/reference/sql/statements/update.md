---
redirect_from:
    - /docs/sql/statements/update
title: "UPDATE: change rows, update from joins"
sidebar_label: UPDATE
description: "Change column values in existing rows with UPDATE ... SET and a WHERE filter, or update one table from another with FROM and joins."
split: headings
sidebar_position: 43
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './update.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `UPDATE` statement modifies the values of rows in a table.

## Examples

For every row where `i` is `NULL`, set the value to 0 instead:

<SqlLogicTest id="reference/sql/statements/update/example_001" />

Set all values of `i` to 1 and all values of `j` to 2:

<SqlLogicTest id="reference/sql/statements/update/example_002" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

`UPDATE` changes the values of the specified columns in all rows that satisfy the condition. Only the columns to be modified need be mentioned in the `SET` clause; columns not explicitly modified retain their previous values. A list of columns takes a list of values at once, and the two forms mix: `SET (a, b) = (1, 2), c = 3`. It also takes the columns of a sub-select in their order, `SET (a, b) = (SELECT x, y FROM s WHERE s.id = t.id)`, and is set to `NULL` where that finds no row. A single value, also the only column of a sub-select, goes into every column of the list. `INSERT ... ON CONFLICT DO UPDATE SET` and the `UPDATE SET` of `MERGE` take the same lists.

## Update from Other Table

A table can be updated based upon values from another table. This can be done by specifying a table in a `FROM` clause, or using a sub-select statement. Both approaches have the benefit of completing the `UPDATE` operation in bulk for increased performance.

<SqlLogicTest id="reference/sql/statements/update/example_003" />

<SqlLogicTest id="reference/sql/statements/update/example_004" />

Or:

<SqlLogicTest id="reference/sql/statements/update/example_005" />

<SqlLogicTest id="reference/sql/statements/update/example_006" />

## Update from Same Table

The only difference between this case and the above is that a different table alias must be specified on both the target table and the source table.
In this example `AS true_original` and `AS new` are both required.

<SqlLogicTest id="reference/sql/statements/update/example_007" />

## Update Using Joins

To select the rows to update, `UPDATE` statements can use the `FROM` clause and express joins via the `WHERE` clause. For example:

<SqlLogicTest id="reference/sql/statements/update/example_008" />

A row that the join matches more than once is updated once, with the values of one of its matches; which match is not defined. It is counted and returned by `RETURNING` once.

To increase the revenue of all cities in France, join the `city` and the `country` tables, and filter on the latter:

<SqlLogicTest id="reference/sql/statements/update/example_009" />

<SqlLogicTest id="reference/sql/statements/update/example_010" />

`RETURNING` reads the joined tables too, and `RETURNING *` lists their columns after those of the updated table:

<SqlLogicTest id="reference/sql/statements/update/example_011" />

`old` and `new` are the row before and after the change. `RETURNING WITH (OLD AS o, NEW AS n)` gives them other names, for a statement that reads a table called `old` or `new`.

<SqlLogicTest id="reference/sql/statements/update/example_012" />

## Upsert (Insert or Update)

See the [Insert documentation](./insert.md#on-conflict-clause) for details.

To keep the old version of a row instead of overwriting it, see [SCD Type 2 with MERGE](../../../analytics/upserts-and-history.md).
