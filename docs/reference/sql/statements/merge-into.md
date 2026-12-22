---
redirect_from:
    - /docs/sql/statements/merge_into
title: MERGE INTO
description: "Upsert with MERGE INTO: match source rows to a table on any condition, then update, insert or delete them in one statement."
split: headings
sidebar_position: 33
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './merge-into.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`MERGE INTO` pairs the rows of a source with the rows of a table by a condition you write, then updates, inserts or deletes rows in one statement. `INSERT INTO ... ON CONFLICT` finds the conflicting rows through a primary key or a unique constraint, so on a table without one it can't update them. `MERGE INTO` needs no key, so it can upsert, an `INSERT` plus an [`UPDATE`](./update.md), into a table that has no primary key.

## Examples

The examples change this small table of stock:

<SqlLogicTest id="reference/sql/statements/merge-into/example_001" />

The simplest upsert takes whole rows from the source in the `USING` clause. `WHEN MATCHED THEN UPDATE`, with no `SET`, overwrites a matched row with its source row, and `WHEN NOT MATCHED THEN INSERT` inserts a source row that matches nothing. Both take the source columns by position.

<SqlLogicTest id="reference/sql/statements/merge-into/example_002" />

That example replaces a whole row when `sku` matches. Often the source is a _change set_ instead: keys, and the values that changed. `SET` names the columns to update. When the match compares columns of the same name in the source and the table, `USING` can name them in place of an `ON` condition.

<SqlLogicTest id="reference/sql/statements/merge-into/example_003" />

A _delete set_ holds only the keys of the rows to remove.

<SqlLogicTest id="reference/sql/statements/merge-into/example_004" />

A `WHEN` clause can have a condition of its own after `AND`. Of the rows in this delete set, only those with a `qty` under 50 are removed:

<SqlLogicTest id="reference/sql/statements/merge-into/example_005" />

A `MERGE INTO` can have several `WHEN MATCHED` clauses, each with its own condition and its own `UPDATE` or `DELETE`. For each row, the first clause whose condition holds is the one that runs. `RETURNING` lists the rows the statement changed, and `merge_action` tells what happened to each. `INSERT BY NAME` takes the source columns by name, and fills the other columns of the table with their defaults, `NULL` for a column without one.

<SqlLogicTest id="reference/sql/statements/merge-into/example_006" />

`WHEN NOT MATCHED BY SOURCE` acts on the rows of the table that no source row matches. Here the source lists every row the table should keep, and the other rows are deleted:

<SqlLogicTest id="reference/sql/statements/merge-into/example_007" />

`WHEN NOT MATCHED BY TARGET` can be written too, and it does the same as `WHEN NOT MATCHED`: a `WHEN NOT MATCHED` clause without `BY` looks at the target, so both act on the source rows that match no row of the table.

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

## See also

- [SCD Type 2 in SQL](../../../analytics/upserts-and-history.md): keep the history of changing rows in a Slowly Changing Dimension Type 2 table
