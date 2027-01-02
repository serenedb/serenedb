---
title: "Cursors: DECLARE, FETCH, MOVE and CLOSE"
sidebar_label: DECLARE / FETCH
description: "Read a large result in parts with a cursor: open it with DECLARE, read rows with FETCH, skip them with MOVE, and keep it after COMMIT with WITH HOLD."
split: headings
sidebar_position: 29
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A cursor reads the result of a query in parts, so a client never has to hold more rows than it asks for. Many drivers use one behind the scenes, such as psycopg with its named cursors and Django with `QuerySet.iterator()`.

## Examples

Open a cursor in a transaction, read its rows in parts and close it:

<SqlLogicTest id="reference/sql/statements/cursors/forward" />

A `SCROLL` cursor also goes back:

<SqlLogicTest id="reference/sql/statements/cursors/scroll" />

A cursor `WITH HOLD` stays open after its transaction:

<SqlLogicTest id="reference/sql/statements/cursors/hold" />

## DECLARE

```sql
DECLARE name [ BINARY ] [ ASENSITIVE | INSENSITIVE ] [ [ NO ] SCROLL ]
    CURSOR [ { WITH | WITHOUT } HOLD ] FOR query
```

`DECLARE` opens a cursor for a `SELECT` or `VALUES`. The cursor returns the rows as they were at this moment: changes that the transaction makes later don't show.

| Option | Effect |
| :--- | :--- |
| `SCROLL` | The cursor goes forward and backward. The server keeps its whole result, in memory or, if it is large, in temporary files. |
| `NO SCROLL` | The cursor only goes forward. Without either option it can go back as long as it hasn't returned rows. |
| `WITH HOLD` | The cursor stays open after its transaction, until it is closed or the session ends. The commit computes the rows that are left and keeps them. A rollback closes the cursor. |
| `WITHOUT HOLD` | The cursor closes with its transaction, and `DECLARE` needs a transaction block. This is the default. |
| `BINARY` | `FETCH` returns values in the binary format to clients that send it as a simple query, such as psql. |
| `INSENSITIVE`, `ASENSITIVE` | No effect: every cursor is insensitive to later changes. |

A cursor that is read from the first row to the last needs no memory for the rows still to come. When the transaction runs other statements in between, the server keeps those rows, in memory or in temporary files.

## FETCH and MOVE

```sql
FETCH [ direction ] [ FROM | IN ] name
MOVE [ direction ] [ FROM | IN ] name
```

`FETCH` returns rows, and `MOVE` skips them and tells how many. Both leave the cursor on the last row that they reached:

| Direction | Rows |
| :--- | :--- |
| `NEXT`, `FORWARD` or nothing | The next row |
| `n`, `FORWARD n` | The next `n` rows |
| `ALL`, `FORWARD ALL` | All rows that are left |
| `PRIOR`, `BACKWARD` | The row before |
| `BACKWARD n`, `BACKWARD ALL` | The `n` rows before, or all of them, the nearest first |
| `FIRST`, `LAST` | The first or the last row |
| `ABSOLUTE n` | Row `n`, counted from the end when `n` is negative |
| `RELATIVE n` | The `n`th row from here, backward when `n` is negative. `RELATIVE 0` returns the current row again |

The name can also be the one of a portal that the client bound through the protocol, as asyncpg's cursors do: their `forward()` sends a `MOVE`. Such a portal only goes forward.

A cursor that can't go back fails with SQLSTATE `55000`:

```text
ERROR:  cursor can only scan forward
HINT:  Declare it with SCROLL option to enable backward scan.
```

## CLOSE

```sql
CLOSE { name | ALL }
```

`CLOSE` closes one cursor or all of the session. [`pg_cursors`](../../system-catalogs/pg-catalog.md) lists the open ones.

`UPDATE ... WHERE CURRENT OF` and `DELETE ... WHERE CURRENT OF` are not supported.
