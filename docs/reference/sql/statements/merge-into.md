---
redirect_from:
    - /docs/sql/statements/merge_into
title: "MERGE INTO: upsert rows in SQL"
sidebar_label: MERGE INTO
description: "Upsert with MERGE INTO: match source rows on any condition, then update, insert or delete them in one statement. Examples, and when to use ON CONFLICT."
split: headings
sidebar_position: 33
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './merge-into.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`MERGE INTO` pairs the rows of a source with the rows of a table by a condition you write, then updates, inserts or deletes rows in one statement. Here a delivery of tools is merged into a table of stock, `stock`: the hammer the table has gets its new quantity, and the pliers it lacks are inserted.

<SqlLogicTest id="reference/sql/statements/merge-into/example_001" />

<SqlLogicTest id="reference/sql/statements/merge-into/example_002" />

That is an upsert, an `INSERT` plus an [`UPDATE`](./update.md). `MERGE INTO` needs no primary key for it, so it can upsert into a table that has none, and it can delete rows in the same statement.

<a id="examples"></a>

## WHEN MATCHED and WHEN NOT MATCHED

The source comes after `USING`, and the condition that pairs its rows with the rows of the table after `ON`. Each `WHEN` clause then says what happens to a pair or to a row left alone:

| Clause | Acts on | Can do |
| --- | --- | --- |
| `WHEN MATCHED` | a row of the table and the source row it matches | `UPDATE`, `DELETE` |
| `WHEN NOT MATCHED` | a source row that matches no row of the table | `INSERT` |
| `WHEN NOT MATCHED BY SOURCE` | a row of the table that no source row matches | `UPDATE`, `DELETE` |

The upsert above takes whole rows from the source in the `USING` clause. `WHEN MATCHED THEN UPDATE`, with no `SET`, overwrites a matched row with its source row, and `WHEN NOT MATCHED THEN INSERT` inserts a source row that matches nothing. Both take the source columns by position, one for each column of the table that isn't [generated](create-table.md#generated-columns).

That example replaces a whole row when `sku` matches. Often the source is a _change set_ instead: keys, and the values that changed. `SET` names the columns to update. When the match compares columns of the same name in the source and the table, `USING` can name them in place of an `ON` condition.

<SqlLogicTest id="reference/sql/statements/merge-into/example_003" />

A `MERGE INTO` can have several `WHEN MATCHED` clauses, each with its own condition after `AND` and its own `UPDATE` or `DELETE`. For each row, the first clause whose condition holds is the one that runs. `RETURNING` lists the rows the statement changed, and the function `merge_action()` tells what happened to each. It reads the source as well as the table: `RETURNING *` lists the columns of the source, then those of the table. `INSERT BY NAME` takes the source columns by name, and fills the other columns of the table with their defaults, `NULL` for a column without one.

<SqlLogicTest id="reference/sql/statements/merge-into/example_006" />

`WHEN NOT MATCHED BY TARGET` can be written too, and it does the same as `WHEN NOT MATCHED`: a `WHEN NOT MATCHED` clause without `BY` looks at the target, so both act on the source rows that match no row of the table.

## Delete with MERGE

A _delete set_ holds only the keys of the rows to remove.

<SqlLogicTest id="reference/sql/statements/merge-into/example_004" />

A `WHEN` clause can have a condition of its own after `AND`. Of the rows in this delete set, only those with a `qty` under 20 are removed:

<SqlLogicTest id="reference/sql/statements/merge-into/example_005" />

`WHEN NOT MATCHED BY SOURCE` acts on the rows of the table that no source row matches. Here the source lists every row the table should keep, and the other rows are deleted:

<SqlLogicTest id="reference/sql/statements/merge-into/example_007" />

A `MERGE INTO` that deletes rows checks primary keys and unique constraints once, when all of its clauses have run. So another clause can give a row the key of a deleted one.

## MERGE or INSERT ... ON CONFLICT?

[`INSERT INTO ... ON CONFLICT`](insert.md#on-conflict-clause) finds the conflicting rows through a primary key or a unique constraint, so on a table without one it can't update them. `stock` has no key on `sku`:

<SqlLogicTest id="reference/sql/statements/merge-into/example_008" />

On a table with a primary key, both statements upsert. `INSERT ... ON CONFLICT DO UPDATE` is the shorter one:

<SqlLogicTest id="reference/sql/statements/merge-into/example_009" />

The same upsert with `MERGE INTO`:

<SqlLogicTest id="reference/sql/statements/merge-into/example_010" />

A source that brings the same key twice fails both statements, `MERGE INTO` as soon as two source rows match one row of the table. Remove the duplicates from the source first, with `DISTINCT ON` or a `GROUP BY`:

<SqlLogicTest id="reference/sql/statements/merge-into/example_011" />

| | `MERGE INTO` | `INSERT ... ON CONFLICT` |
| --- | --- | --- |
| Finds existing rows by | any condition in `ON` or `USING` | a primary key or a unique constraint |
| Table without a key | upserts | can't update |
| Delete rows | `WHEN MATCHED THEN DELETE`, `WHEN NOT MATCHED BY SOURCE THEN DELETE` | no |
| Different actions per row | several `WHEN` clauses, each with its own condition | one `DO UPDATE` with a `WHERE` |
| Skip existing rows | leave out `WHEN MATCHED` | `ON CONFLICT DO NOTHING` |

Use `INSERT ... ON CONFLICT` for a plain upsert by key, and `MERGE INTO` when the match is not a key, when rows have to be deleted, or when rows need different actions.

## Keep history (SCD Type 2)

A table can keep every version of a row instead of overwriting it: `MERGE INTO` closes the versions that changed, and an `INSERT` adds the new ones. [SCD Type 2 with MERGE](../../../analytics/upserts-and-history.md) builds such a table step by step and queries the state on any day.

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

## See also

- [SCD Type 2 in SQL](../../../analytics/upserts-and-history.md): keep the history of changing rows in a Slowly Changing Dimension Type 2 table
- [INSERT](insert.md): add rows, and upsert by key with `ON CONFLICT`
