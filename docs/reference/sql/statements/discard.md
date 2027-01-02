---
redirect_from:
    - /docs/sql/statements/discard
title: "DISCARD: reset a session"
sidebar_label: DISCARD
description: "Reset a session with DISCARD ALL, as connection poolers do between clients, or drop its temporary tables and other objects with DISCARD TEMP."
split: headings
sidebar_position: 26
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `DISCARD` statement releases state the current session has built up, so a connection can be handed to the next client as if it were new. Connection poolers run `DISCARD ALL` between clients. [Connection pools](../../../get-started/connect.md#connection-pools) describes what a pool needs from the server.

## Targets

| Statement | Effect |
|---|---|
| `DISCARD ALL` | Everything below, plus `SET SESSION AUTHORIZATION DEFAULT`, `RESET ALL`, `DEALLOCATE ALL` and `CLOSE ALL`: every prepared statement and [cursor](./cursors.md) of the session is dropped, the session authorization returns to the role that logged in, and every other setting the session changed, `role` included, returns to the value the session started with. |
| `DISCARD TEMP` | Drops the temporary objects of the session: tables, views, sequences, functions, types, text search dictionaries and jobs, the databases and servers that it attached with [`ATTACH`](./attach.md), and its temporary [secrets](../../../data/object-storage/credentials.md#persistent-secrets). `DISCARD TEMPORARY` is the same statement. |
| `DISCARD SEQUENCES` | Forgets the session's sequence state: `currval` fails for every sequence until the next `nextval` on it. |
| `DISCARD PLANS` | Accepted and has no effect: prepared statements stay prepared. |

`DISCARD ALL` cannot run inside a transaction block. A `DISCARD TEMP` inside a transaction is undone by `ROLLBACK`.

## Examples

Drop the temporary objects of the session:

<SqlLogicTest id="reference/sql/statements/discard/example_001" />

Reset the session: the setting returns to its default and the prepared statement is gone:

<SqlLogicTest id="reference/sql/statements/discard/example_002" />

`DISCARD ALL` is rejected inside a transaction block:

<SqlLogicTest id="reference/sql/statements/discard/example_003" />
