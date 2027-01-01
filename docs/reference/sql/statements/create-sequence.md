---
redirect_from:
    - /docs/sql/statements/create_sequence
title: CREATE SEQUENCE
description: "Create a sequence with CREATE SEQUENCE and set its start, increment and limits. Fill primary keys with nextval, and change or restart it with ALTER SEQUENCE."
split: headings
sidebar_position: 17
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-sequence.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

`CREATE SEQUENCE` creates a sequence: a generator that hands out numbers one after another.

## Examples

A sequence that counts up from 1:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_001" />

A sequence that starts at another number:

<SqlLogicTest id="sql/statements/create_sequence/start_value/example_002" />

`INCREMENT BY` sets the step between numbers. A step of 2 from 1 gives the odd numbers:

<SqlLogicTest id="sql/statements/create_sequence/increment_by/example_003" />

A negative `INCREMENT BY` makes the sequence count down:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_004" />

A sequence doesn't cycle by default. After an ascending sequence has handed out its `MAXVALUE`, the next `nextval` fails with SQLSTATE `2200H`:

<SqlLogicTest id="sql/statements/create_sequence/maxvalue/example_005" />

With `CYCLE`, the sequence starts over and runs through the same numbers again. After an ascending sequence has handed out its `MAXVALUE`, the next value is its `MINVALUE`, which can be lower than its `START` value:

<SqlLogicTest id="sql/statements/create_sequence/cycle/example_006" />

### Creating and Dropping Sequences

A sequence is created and dropped like the other objects of the catalog.

Replace a sequence that exists:

<SqlLogicTest id="sql/statements/create_sequence/or_replace/example_007" />

Create the sequence only when there is none of that name:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_008" />

Drop a sequence:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_009" />

Drop a sequence when it exists:

<SqlLogicTest id="reference/sql/statements/create-sequence/example_010" />

### Using Sequences for Primary Keys

A sequence can supply the `DEFAULT` of a column in a [`CREATE TABLE` statement](./create-table.md).

Here a sequence fills an integer [primary key](../constraints.md#primary-key-and-unique-constraint):

<SqlLogicTest id="sql/statements/create_sequence/primary_key_default/example_011" />

`ALTER TABLE ... ADD COLUMN ... DEFAULT nextval(...)` adds such a column to a table that already has rows. The rows already there get numbers from the sequence, and the rows inserted later go on from there:

<SqlLogicTest id="sql/statements/create_sequence/alter_table_default/example_012" />

### Selecting the Next Value

`nextval` returns the next number of a sequence:

<SqlLogicTest id="sql/statements/create_sequence/nextval_usage/example_013" />

The same sequence in an `INSERT`:

<SqlLogicTest id="sql/statements/create_sequence/insert_nextval/example_014" />

### Selecting the Current Value

`currval` shows the current number of a sequence: the value that `nextval` returned last in this session. So the session must call `nextval` first. Before that, `currval` fails with `currval: sequence is not yet defined in this session` (SQLSTATE `55000`).

<SqlLogicTest id="sql/statements/create_sequence/currval/example_015" />

A sequence can also be read like a table with one row. It needs the `SELECT` privilege, and no call of `nextval` before. `last_value` is the number that any session took last, and `is_called` is `false` while `last_value` is still to come, as in a new sequence:

<SqlLogicTest id="reference/sql/statements/create-sequence/select_from_001" />

### Caching Values

With `CACHE`, each session takes that many numbers at once and hands them out from memory, as in PostgreSQL:

<SqlLogicTest id="sql/statements/create_sequence/cache/example_019" />

### Changing a Sequence

`ALTER SEQUENCE` takes the [options](#parameters) of `CREATE SEQUENCE`, changes the ones that it names and keeps the others:

<SqlLogicTest id="reference/sql/statements/create-sequence/alter_001" />

The numbers go on from the last one, which has to be within the new limits. A new type with `AS` brings its own limits, unless the sequence has others. The change is part of the transaction, like a restart.

### Restarting a Sequence

`ALTER SEQUENCE ... RESTART` puts a sequence back at its start value, and `RESTART WITH value` at the given value: the next `nextval` returns that value. As in PostgreSQL, the restart is part of the transaction, so when the transaction rolls back, the sequence goes on from where it was. [`TRUNCATE ... RESTART IDENTITY`](./delete.md#the-truncate-statement) restarts the sequences that the truncated tables own, through `SERIAL` columns or `OWNED BY`, in the same way.

`setval('name', value)` sets a sequence to a value, and the next `nextval` returns the value after it. A `setval` stays in effect when its transaction rolls back. A value outside the limits of the sequence fails, with SQLSTATE `22003` in `setval` and with SQLSTATE `22023` in `RESTART WITH`.

<SqlLogicTest id="sql/statements/create_sequence/restart/example_020" />

### Moving a Sequence

`ALTER SEQUENCE ... SET SCHEMA` moves a sequence to another schema, with its current value. It needs the `CREATE` privilege on the target schema, and fails when that schema already has a relation of the same name.

A sequence that a table owns, such as the sequence of a `SERIAL` column, moves only with its table, through [`ALTER TABLE ... SET SCHEMA`](./alter-table.md#set-schema). A sequence that a column default uses moves on its own, and the default follows it.

<SqlLogicTest id="sql/statements/create_sequence/set_schema/example_021" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

`CREATE SEQUENCE` creates a sequence number generator.

With a schema name, the sequence goes into that schema, and without one into the current schema. A temporary sequence goes into `pg_temp`, so it takes no other schema name. The name of the sequence must be free in its schema: no table, view or index there may have it, and neither may another sequence.

Once the sequence exists, the function `nextval` draws numbers from it.

## Parameters

| Name                  | Description |
| :-------------------- | :---------- |
| `AS data_type`        | The type of the sequence: `SMALLINT`, `INTEGER` or `BIGINT`, the default. As in PostgreSQL, the type sets the default `maxvalue`, or the default `minvalue` of a descending sequence, and `minvalue` and `maxvalue` have to fit in it. `nextval` returns a `BIGINT` whatever the type. |
| `OWNED BY`            | `OWNED BY table.column`, or `schema.table.column`, makes the sequence belong to a column of a table. Dropping the table or the column drops the sequence, `TRUNCATE ... RESTART IDENTITY` restarts it, and `pg_get_serial_sequence` returns it for that column. When the default of another column, in this table or another, calls `nextval` on the sequence, dropping the owning column fails unless it says `CASCADE`, which drops those defaults too. Dropping the sequence itself keeps the table. The table must be in the schema of the sequence and have the same owner as the sequence. From then on the sequence changes owner only with its table: `ALTER SEQUENCE ... OWNER TO` another role fails with `cannot change owner of sequence`. `OWNED BY NONE`, the default, leaves the sequence on its own. `ALTER SEQUENCE name OWNED BY ...` sets or removes the owning column of an existing sequence, and a column default that calls `nextval` on the sequence depends on it either way. |
| `cache`               | `CACHE cache` sets how many numbers a session takes from the sequence at once and keeps in memory, which makes `nextval` faster. The default and the minimum is 1: one number at a time, without a cache. As in PostgreSQL, a cache belongs to its session. With a cache larger than 1, the numbers that different sessions hand out interleave, and the numbers a session took but didn't use are lost when it disconnects. |
| `CYCLE` or `NO CYCLE` | With `CYCLE`, an ascending sequence that reached its `maxvalue` goes on from its `minvalue`, and a descending sequence that reached its `minvalue` goes on from its `maxvalue`. With `NO CYCLE`, every `nextval` after the sequence reached its limit fails. `NO CYCLE` is the default. |
| `increment`           | `INCREMENT BY increment` sets the number added to the current value to make the next one. A positive increment makes an ascending sequence, and a negative one a descending sequence. The default is 1. |
| `maxvalue`            | `MAXVALUE maxvalue` sets the largest value of the sequence. Without it, or with `NO MAXVALUE`, the default applies: 2^63 - 1 for an ascending sequence and -1 for a descending one. |
| `minvalue`            | `MINVALUE minvalue` sets the smallest value the sequence can give. Without it, or with `NO MINVALUE`, the default applies: 1 for an ascending sequence and -2^63 for a descending one. |
| `name`                | The name of the sequence to create, which can include its schema. |
| `start`               | `START WITH start` lets the sequence begin at any value. By default an ascending sequence begins at its `minvalue`, and a descending one at its `maxvalue`. |
| `TEMPORARY` or `TEMP` | The sequence exists only for this session, and is dropped when the session ends. While it exists, the session doesn't see a permanent sequence of the same name, unless it names that one with its schema. |

`INCREMENT`, `MINVALUE`, `MAXVALUE`, `START` and `CACHE` take whole numbers: a fraction such as `1.5` fails with `invalid input syntax for type bigint: "1.5"`, as in PostgreSQL.

<DocCallout type="tip">
Sequences compute with `BIGINT` numbers, so their range can't go beyond that of an eight-byte integer: -9223372036854775808 to 9223372036854775807.
</DocCallout>

## Limitations

As in PostgreSQL, a sequence can skip values after a crash: at most one step, plus the values sessions had cached. A step starts at 32 values. It grows to one sixteenth of the values taken so far, rounded up to a power of two, and is at most 4096. With a `CACHE` larger than that, it is the `CACHE` size. A committed value is never handed out twice. A value drawn by a transaction that never committed can be handed out again after the crash. A `setval` survives a crash once its transaction has committed. A server that stopped cleanly skips nothing.

`ALTER SEQUENCE` and `TRUNCATE ... RESTART IDENTITY` take effect for other sessions when their transaction commits; until then `nextval` goes on for them, also with the values they have cached. A transaction that writes rows with values of a sequence fails at its `COMMIT` with a serialization error (`40001`) when another transaction is restarting that sequence, or changing its increment, its limits or `CYCLE`, or has done so meanwhile, since the sequence would give those values again; PostgreSQL makes it wait instead. Other transactions use the restarted sequence from their next statement on, also when they keep their snapshot, as under `REPEATABLE READ`. A rename of the sequence stops nobody.

A column that has a sequence as its `DEFAULT` depends on that sequence. `ALTER TABLE ... ALTER COLUMN ... SET DEFAULT` changes the default. Here it becomes `NULL`, so the rows inserted afterwards don't take numbers from the sequence:

<SqlLogicTest id="sql/statements/create_sequence/drop_dependency/example_016" />

While a column default still calls `nextval(...)` on the sequence, dropping the sequence fails:

<SqlLogicTest id="sql/statements/create_sequence/drop_dependency_restrict/example_017" />

As the hint in the error says, `CASCADE` drops the sequence anyway. It removes the column default with the dependency, and keeps the table and its rows:

<SqlLogicTest id="sql/statements/create_sequence/drop_dependency_cascade/example_018" />
