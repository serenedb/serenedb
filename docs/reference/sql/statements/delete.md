---
redirect_from:
    - /docs/sql/statements/delete
title: "DELETE: remove rows, or TRUNCATE a table"
sidebar_label: DELETE
description: "Remove rows from a table with DELETE and a WHERE clause, return the deleted rows with RETURNING, or empty whole tables with TRUNCATE."
split: headings
sidebar_position: 24
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './delete.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `DELETE` statement removes rows from the table identified by the table-name. If the `WHERE` clause is not present, all records in the table are deleted. If a `WHERE` clause is supplied, then only those rows for which the `WHERE` clause results in true are deleted. Rows for which the expression is false or `NULL` are retained.

## Examples

Remove the rows matching the condition `i = 2` from the database:

<SqlLogicTest id="reference/sql/statements/delete/example_001" />

Delete all rows in the table `tbl`:

<SqlLogicTest id="reference/sql/statements/delete/example_002" />

### `USING` Clause

The `USING` clause allows deleting based on the content of other tables or subqueries. A row that several rows of the `USING` clause match is deleted, counted and returned by `RETURNING` once.

### `RETURNING` Clause

The `RETURNING` clause allows returning the deleted values. It uses the same syntax as the `SELECT` clause except the `DISTINCT` modifier is not supported.

<SqlLogicTest id="reference/sql/statements/delete/example_003" />

It reads the tables of the `USING` clause too, and `RETURNING *` lists their columns after those of the deleted rows:

<SqlLogicTest id="reference/sql/statements/delete/example_008" />

### Retention

A [job](./create-job.md) that deletes rows older than a cutoff keeps a table to a retention period:

<SqlLogicTest id="reference/sql/statements/delete/example_007" />

The write-ahead log (WAL) space of a delete grows with the number of stretches of consecutive rows it removes, not with the number of rows: the oldest rows of a table filled in time order are one stretch, however many rows go. Rows deleted one by one from among rows that stay are a stretch each. Finding the rows to delete still reads each of them.

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

## The `TRUNCATE` Statement

The `TRUNCATE` statement removes all rows from a table, like `DELETE FROM` without a `WHERE` clause, but it needs the `TRUNCATE` privilege on the table instead of `DELETE`, and the table's `DELETE` triggers don't fire:

<SqlLogicTest id="reference/sql/statements/delete/example_004" />

`TRUNCATE` can name several tables; they are emptied in one transaction, so either all of them are emptied or, if any of them fails, none is. As in PostgreSQL, a table that another table references with a foreign key can only be truncated together with the referencing table. By default (`RESTRICT`) the statement is refused otherwise, even when the referencing table holds no rows. `CASCADE` also truncates every table that references a truncated table, and the tables that reference those, and names each of them in a notice:

<SqlLogicTest id="reference/sql/statements/delete/example_005" />

`RESTART IDENTITY` also restarts the sequences the truncated tables own, those behind their `SERIAL` columns and those attached with [`OWNED BY`](./create-sequence.md), so new rows are numbered from the start again. It needs the ownership of these sequences. `CONTINUE IDENTITY`, the default, leaves them where they are. The restart belongs to the transaction: if it rolls back, the sequences continue where they were:

<SqlLogicTest id="reference/sql/statements/delete/example_006" />

PostgreSQL makes `TRUNCATE` wait for the transactions that are writing to the table. In SereneDB, `TRUNCATE` removes the rows its snapshot sees, like a `DELETE` without `WHERE` that costs no more than the number of segments: other transactions keep writing to the table meanwhile, and rows they commit after the truncating transaction's snapshot stay in the table. Like `DELETE`, it fails with a serialization error (`40001`) when another transaction has deleted or updated some of those rows and committed after its snapshot, and the transaction can be retried.

## Limitations on Reclaiming Memory and Disk Space

Running `DELETE` does not reclaim space at once: a deleted row stays in its segment until compaction rewrites that segment. [Background compaction](../../../search/visibility-and-maintenance.md#background-compaction) drops deleted rows as it merges segments, and [`VACUUM (COMPACT_TABLE)`](./vacuum.md) rewrites a table's segments without them at once.
