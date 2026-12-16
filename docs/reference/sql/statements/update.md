---
redirect_from:
    - /docs/sql/statements/update
title: UPDATE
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

`UPDATE` changes the values of the specified columns in all rows that satisfy the condition. Only the columns to be modified need be mentioned in the `SET` clause; columns not explicitly modified retain their previous values.

## Large Updates

The values an `UPDATE` writes stay in memory until it commits. An `UPDATE` whose values do not fit in the [memory limit](../../settings.md#memory-limit) fails with an out-of-memory error and changes no rows. Raise the limit, or update the rows in parts, each in its own transaction.

The values of a committed `UPDATE` use memory until [background compaction](../../../search/visibility-and-maintenance.md#background-compaction) writes them to the files of the table, so a part that fails can succeed when it runs again a few seconds later.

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

## Upsert (Insert or Update)

See the [Insert documentation](./insert.md#on-conflict-clause) for details.
