---
redirect_from:
    - /docs/sql/statements/create_database
title: CREATE DATABASE
description: "Create a database with CREATE DATABASE, set its owner, storage options and connection limits, and remove it with DROP DATABASE."
split: headings
sidebar_position: 10
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-database.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CREATE DATABASE` statement creates a new, empty database. A single SereneDB server can host many independent databases (the default is `postgres`); switch between them with [`USE`](./use.md) or by connecting to one directly.

## Examples

Create a database named `app_production`:

<SqlLogicTest id="reference/sql/statements/create-database/example_001" />

Use `IF NOT EXISTS` so the statement succeeds even when the database already exists, instead of raising an error:

<SqlLogicTest id="reference/sql/statements/create-database/example_002" />

The role that creates a database owns it. `OWNER role`, also written `WITH OWNER = role`, makes another role the owner; the creating role must be able to `SET ROLE` to it, and otherwise the statement fails with `must be able to SET ROLE "role"`. Creating a database requires a superuser or a role with the `CREATEDB` attribute.

Once created, you can connect to it like any other database — for example with `psql`:

```sh
psql -h localhost -p 7890 -d app_production
```

As an alternative to reconnecting, switch to the new database within the current session with the [`USE`](./use.md) statement:

<SqlLogicTest id="reference/sql/statements/create-database/example_003" />

## Storage options

`WITH` sets how the new database stores its tables:

<SqlLogicTest id="reference/sql/statements/create-database/example_004" />

| Option           | Description                                                                         | Default  |
|------------------|-------------------------------------------------------------------------------------|----------|
| `BLOCK_SIZE`     | The block size in bytes of the tables created in the database: a power of two from 16384 to 262144. | `262144` |
| `ROW_GROUP_SIZE` | The number of rows in a row group of the tables created in the database: a multiple of 2048. | `122880` |

The options are stored with the database and become the defaults of the tables created in it; a table's own `WITH (block_size = …)` or `WITH (row_group_size = …)` overrides them. Any other option is refused.

## Tablespace

`[WITH] TABLESPACE [=] name` creates the database in a [tablespace](./create-tablespace.md): its tables and its inverted indexes on views go there unless they name another tablespace. Without `TABLESPACE`, a database is created in `pg_default`, the server directory. `pg_database.dattablespace` shows the tablespace of a database, and a tablespace holding a database cannot be dropped.

A database created inside a transaction is visible to other sessions only once that transaction commits. When two transactions create a database of the same name, the one that commits second fails.

## Connection limits

Two options control who may connect to a database. `CREATE DATABASE` takes them in any order with `OWNER`, and `ALTER DATABASE name [WITH] option ...` changes them later; only the owner of the database, a member of the owning role or a superuser may run it:

<SqlLogicTest id="reference/sql/statements/create-database/example_007" />

| Option                         | Description                                                                                                                       | Default |
|--------------------------------|-----------------------------------------------------------------------------------------------------------------------------------|---------|
| `CONNECTION LIMIT [=] n`       | How many sessions may be connected to the database at once, over the PostgreSQL protocol and the HTTP APIs together; `-1` means no limit. | `-1`    |
| `ALLOW_CONNECTIONS [=] TRUE \| FALSE` | Whether the database accepts new connections at all.                                                                       | `TRUE`  |

A login beyond the limit fails with `too many connections for database "name"`. Superusers are not held to the limit, though their sessions count towards it. A login to a database that does not allow connections fails with `database "name" is not currently accepting connections`, for superusers too. Sessions already connected stay connected when either option changes. A session cannot disallow connections to the database it is connected to: that fails with `cannot disallow connections for current database`. Giving an option twice in one statement fails with `conflicting or redundant options`, and a limit below `-1` with `invalid connection limit`. `pg_database` shows the options as `datconnlimit` and `datallowconn`.

## Dropping a database

`DROP DATABASE [IF EXISTS] name [[WITH] (FORCE)] [CASCADE | RESTRICT]` removes a database together with its tables, indexes and files. With `IF EXISTS`, dropping a missing database is not an error. As in PostgreSQL, it cannot run inside a transaction block and cannot be rolled back:

<SqlLogicTest id="reference/sql/statements/create-database/example_005" />

Only the owner of a database, or a member of the owning role, can drop it. A database that other sessions are connected to, or have switched to with `USE`, cannot be dropped: as in PostgreSQL, `DROP DATABASE` gives them five seconds to leave and fails if any is still there then, and the hint names their processes. `WITH (FORCE)` ends these sessions first. The database's own [jobs](./create-job.md) don't count as sessions: `DROP DATABASE` drops them with the database and interrupts their running runs, as `DROP JOB` does. Neither can the database the session itself is connected to or has switched to with `USE` be dropped:

<SqlLogicTest id="reference/sql/statements/create-database/example_006" />

`DROP DATABASE` is rejected while objects of other databases depend on objects of this one, unless `CASCADE` is given, which drops those dependents too; see [Dependencies across Databases](./drop.md#dependencies-across-databases). A database created with `CREATE DATABASE` cannot be removed with `DETACH`.

A transaction that wrote to a database dropped by another session fails at commit.

A database that has [subscriptions](./create-subscription.md) cannot be dropped; drop its subscriptions first.

## See also

- [ATTACH / DETACH](./attach.md) — attach another database
- [USE](./use.md) — switch the active database

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
