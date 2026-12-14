---
redirect_from:
    - /docs/sql/statements/create_sequence
title: CREATE SEQUENCE
description: "Create a sequence with CREATE SEQUENCE and set its start, increment and limits. Fill primary keys with nextval, and restart the sequence with ALTER SEQUENCE."
split: headings
sidebar_position: 17
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-sequence.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The `CREATE SEQUENCE` statement creates a new sequence number generator.

## Examples

Generate an ascending sequence starting from 1:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_001" />

Generate sequence from a given start number:

<SqlLogicTest id="sql/statements/create_sequence/start_value/example_002" />

Generate odd numbers using `INCREMENT BY`:

<SqlLogicTest id="sql/statements/create_sequence/increment_by/example_003" />

A negative `INCREMENT BY` creates a descending sequence:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_004" />

By default, cycles are not allowed. Once an ascending sequence reaches its `MAXVALUE`, the next call to `nextval` fails with SQLSTATE `2200H`:

<SqlLogicTest id="sql/statements/create_sequence/maxvalue/example_005" />

`CYCLE` allows cycling through the same sequence repeatedly. Once an ascending sequence reaches its `MAXVALUE`, the next value is its `MINVALUE`, which can differ from its `START` value:

<SqlLogicTest id="sql/statements/create_sequence/cycle/example_006" />

### Creating and Dropping Sequences

Sequences can be created and dropped similarly to other catalog items.

Overwrite an existing sequence:

<SqlLogicTest id="sql/statements/create_sequence/or_replace/example_007" />

Only create sequence if no such sequence exists yet:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_008" />

Remove sequence:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_009" />

Remove sequence if exists:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_010" />

### Using Sequences for Primary Keys

Sequences can be used as `DEFAULT` values in [`CREATE TABLE` statements](./create-table.md).

The example below uses a sequence to create an integer [primary key](../constraints.md#primary-key-and-unique-constraint):

<SqlLogicTest id="sql/statements/create_sequence/primary_key_default/example_011" />

You can also add a sequence-backed column to an existing table with `ALTER TABLE ... ADD COLUMN ... DEFAULT nextval(...)`. Existing rows are backfilled from the sequence and subsequent inserts continue from it:

<SqlLogicTest id="sql/statements/create_sequence/alter_table_default/example_012" />

### Selecting the Next Value

To select the next number from a sequence, use `nextval`:

<SqlLogicTest id="sql/statements/create_sequence/nextval_usage/example_013" />

Using this sequence in an `INSERT` command:

<SqlLogicTest id="sql/statements/create_sequence/insert_nextval/example_014" />

### Selecting the Current Value

You may also view the current number from the sequence. `currval` returns the value `nextval` most recently returned in the current session, so the `nextval` function must have already been called in this session before calling `currval`. Otherwise `currval` fails with `currval: sequence is not yet defined in this session` (SQLSTATE `55000`).

<SqlLogicTest id="sql/statements/create_sequence/currval/example_015" />

### Caching Values

`CACHE` makes each session take that many values at a time and hand them out from memory, as PostgreSQL does:

<SqlLogicTest id="sql/statements/create_sequence/cache/example_019" />

### Restarting a Sequence

`ALTER SEQUENCE ... RESTART` sets a sequence back to its start value, and `RESTART WITH value` to the given value: the next `nextval` returns that value. As in PostgreSQL, the restart belongs to the transaction, so if the transaction rolls back, the sequence continues where it was. [`TRUNCATE ... RESTART IDENTITY`](./delete.md#the-truncate-statement) restarts the sequences the truncated tables own, through `SERIAL` columns or `OWNED BY`, the same way. `setval('name', value)` sets a sequence to a value, also when the transaction rolls back, and the next `nextval` returns the value after it. A value outside the limits of the sequence fails with SQLSTATE `22003`.

<SqlLogicTest id="sql/statements/create_sequence/restart/example_020" />

### Moving a Sequence

`ALTER SEQUENCE ... SET SCHEMA` moves a sequence to another schema, keeping its current value. It needs the `CREATE` privilege on the target schema, which must not already hold a relation of that name. A sequence that a table owns, such as that of a `SERIAL` column, moves only with its table through [`ALTER TABLE ... SET SCHEMA`](./alter-table.md#set-schema), and a sequence that a column default uses can't be moved.

<SqlLogicTest id="sql/statements/create_sequence/set_schema/example_021" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

`CREATE SEQUENCE` creates a new sequence number generator.

If a schema name is given then the sequence is created in the specified schema. Otherwise it is created in the current schema. Temporary sequences exist in a special schema, so a schema name may not be given when creating a temporary sequence. The sequence name must be distinct from the name of any other sequence, table, view or index in the same schema.

After a sequence is created, you use the function `nextval` to operate on the sequence.

## Parameters

| Name                  | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| :-------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `AS data_type`        | The optional clause `AS data_type` specifies the data type of the sequence: `smallint`, `integer`, or `bigint` (the default). As in PostgreSQL, the type sets the default `maxvalue` (or `minvalue` for a descending sequence), and `minvalue` and `maxvalue` must fit in it; `nextval` returns `bigint` either way. |
| `OWNED BY`            | The optional clause `OWNED BY table.column` (or `schema.table.column`) makes the sequence belong to that table column: dropping the table or the column drops the sequence, `TRUNCATE ... RESTART IDENTITY` restarts it, and `pg_get_serial_sequence` returns it for that column. If the default of another column, in this table or another, calls `nextval` on the sequence, dropping the column fails unless it says `CASCADE`, which also drops those defaults. Dropping the sequence itself leaves the table. The table must be in the same schema and have the same owner as the sequence, and the sequence then changes owner only with the table: `ALTER SEQUENCE ... OWNER TO` another role fails with `cannot change owner of sequence`. `OWNED BY NONE`, the default, makes the sequence independent. `ALTER SEQUENCE name OWNED BY ...` changes or removes the owner of an existing sequence; a column default that calls `nextval` on the sequence keeps depending on it either way. |
| `cache`               | The optional clause `CACHE cache` specifies how many sequence numbers each session takes at a time and keeps in memory for faster access. The minimum and default value is 1 (one value at a time, no cache). As in PostgreSQL, the cache belongs to the session: with a cache larger than 1, values handed out by different sessions interleave, and the values a session took but did not use are lost when it disconnects. |
| `CYCLE` or `NO CYCLE` | The `CYCLE` option allows the sequence to wrap around when the `maxvalue` or `minvalue` has been reached by an ascending or descending sequence respectively. If the limit is reached, the next number generated will be the `minvalue` or `maxvalue`, respectively. If `NO CYCLE` is specified, any calls to `nextval` after the sequence has reached its limit will return an error. If neither `CYCLE` nor `NO CYCLE` are specified, `NO CYCLE` is the default. |
| `increment`           | The optional clause `INCREMENT BY increment` specifies which value is added to the current sequence value to create a new value. A positive value will make an ascending sequence, a negative one a descending sequence. The default value is 1.                                                                                                                                                                                                                           |
| `maxvalue`            | The optional clause `MAXVALUE maxvalue` determines the maximum value for the sequence. If this clause is not supplied or `NO MAXVALUE` is specified, then default values will be used. The defaults are 2^63 - 1 and -1 for ascending and descending sequences, respectively.                                                                                                                                                                                              |
| `minvalue`            | The optional clause `MINVALUE minvalue` determines the minimum value a sequence can generate. If this clause is not supplied or `NO MINVALUE` is specified, then defaults will be used. The defaults are 1 and -2^63 for ascending and descending sequences, respectively.                                                                                                                                                                                                 |
| `name`                | The name (optionally schema-qualified) of the sequence to be created.                                                                                                                                                                                                                                                                                                                                                                                                      |
| `start`               | The optional clause `START WITH start` allows the sequence to begin anywhere. The default starting value is `minvalue` for ascending sequences and `maxvalue` for descending ones.                                                                                                                                                                                                                                                                                         |
| `TEMPORARY` or `TEMP` | If specified, the sequence object is created only for this session, and is automatically dropped on session exit. Existing permanent sequences with the same name are not visible (in this session) while the temporary sequence exists, unless they are referenced with schema-qualified names.                                                                                                                                                                           |

<DocCallout type="tip">
Sequences are based on `BIGINT` arithmetic, so the range cannot exceed the range of an eight-byte integer (-9223372036854775808 to 9223372036854775807).
</DocCallout>

## Limitations

As in PostgreSQL, a sequence can skip values after a crash: at most one step, plus the values sessions had cached. A step is 32 values for a new sequence. It grows to one sixteenth of the values taken so far, rounded up to a power of two, and is at most 4096. With a `CACHE` larger than that, it is the `CACHE` size. A committed value is never handed out twice. A value drawn by a transaction that never committed can be handed out again after the crash. `setval` is durable when it returns.

While a transaction that restarted or renamed a sequence is open, `nextval` and `setval` on that sequence in other transactions fail with a serialization error (`40001`) instead of waiting for it as in PostgreSQL; a session still hands out the values it has cached. Once that transaction commits, transactions that started before the commit keep getting the error, and later transactions use the restarted or renamed sequence.

When a table column uses a sequence as its `DEFAULT`, the column keeps a dependency on that sequence. The default can be changed with `ALTER TABLE ... ALTER COLUMN ... SET DEFAULT` — here it is reset to `NULL`, so subsequent rows no longer draw from the sequence:

<SqlLogicTest id="sql/statements/create_sequence/drop_dependency/example_016" />

While a table column still depends on the sequence through a `DEFAULT nextval(...)` expression, attempting to drop the sequence results in an error:

<SqlLogicTest id="sql/statements/create_sequence/drop_dependency_restrict/example_017" />

As the error message suggests, you can force dropping by adding `CASCADE`. This removes the dependency and the column default, but keeps the table and its existing data:

<SqlLogicTest id="sql/statements/create_sequence/drop_dependency_cascade/example_018" />
