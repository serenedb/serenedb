---
redirect_from:
    - /docs/sql/statements/attach/postgres
    - /docs/cookbook/database_integration/postgres
title: PostgreSQL
description: "Attach a PostgreSQL database to query, join and write its tables from SereneDB. Keep tables in sync with a subscription, or copy a database once."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Attach a PostgreSQL database to query, join and write its tables from SereneDB. To keep PostgreSQL tables in SereneDB, subscribe to a publication or copy the database once.

PostgreSQL support is built into SereneDB. Queries read the tables on the PostgreSQL server, so nothing is exported or copied first.

## Attach a PostgreSQL database {#attach-a-database}

`ATTACH` with `TYPE postgres` connects to a PostgreSQL database by its [connection string](#connection-string):

<SqlLogicTest id="integrations/databases/postgresql_pgscan/attach" />

Any PostgreSQL-compatible database attaches the same way, not only PostgreSQL itself. That includes another SereneDB server, since SereneDB speaks the PostgreSQL protocol.

Without `TYPE postgres`, `ATTACH` reads the connection string as a file name and fails with `DuckDB database files are not supported`. A connection string that starts with `postgres:`, such as `'postgres:host=localhost dbname=shop'`, needs no `TYPE`.

The tables of the attached database are named `pg.<schema>.<table>`. These statements create a table on the PostgreSQL server and read it back:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/query" />

A query can join PostgreSQL tables with SereneDB tables:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/join_local" />

`ATTACH` and `DETACH` need a superuser. An attachment lasts until `DETACH` or a restart of SereneDB, and every session sees it. Only superusers can query it. To keep the connection across restarts and let other roles use it, [create a foreign server](#keep-the-connection-with-create-server).

## PostgreSQL ATTACH options

The options follow `TYPE postgres` in the parentheses. `READ_ONLY` attaches a database that SereneDB reads and never changes:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/read_only" />

| Option | Meaning | Default |
| --- | --- | --- |
| `READ_ONLY` | Statements that change the database fail. | off |
| `isolation_level` | The isolation level of SereneDB's transactions on PostgreSQL: `'read committed'`, `'repeatable read'` or `'serializable'`. | `'repeatable read'` |
| `remote` | `true` treats the server as remote and `false` as local, see [LIMIT queries on remote servers](#remote-servers). | remote, unless the connection goes to a loopback address or a Unix socket |

## PostgreSQL connection string {#connection-string}

The connection string is a list of `key=value` pairs separated by spaces. `ATTACH`, `postgres_scan` and `CREATE SUBSCRIPTION` take the same keys. The common ones are:

| Key | Meaning | Default |
| --- | --- | --- |
| `host` | Host name, or the directory of a Unix socket | the Unix socket in `/tmp` |
| `hostaddr` | Host IP address, used instead of looking up `host` | |
| `port` | Port | `5432` |
| `user` | PostgreSQL user | the operating system user that runs SereneDB |
| `password` | Password | |
| `dbname` | Database | the user name |
| `passfile` | File with passwords | `~/.pgpass` of the operating system user that runs SereneDB |
| `sslmode` | When to use TLS, such as `require` or `verify-full` | `prefer` |

A subscription connects with other defaults. Without `user`, it connects with the name of the role that owns the subscription. It reads `~/.pgpass` and the `PG*` environment variables only when that role is a superuser.

`ATTACH`, `postgres_scan` and `CREATE SUBSCRIPTION` also take a URI, such as `postgresql://postgres@localhost:5432/shop`. [The PostgreSQL documentation](https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING) describes both forms and every key.

A [`postgres` secret](../../data/object-storage/credentials.md#postgres-secrets) holds these options, so that `ATTACH` and `CREATE SERVER` need no password. An `ATTACH` that a secret or a connection option such as `CONNECT_TIMEOUT` applies to needs the `key=value` form: a URI then fails with `missing "=" after "postgresql://..." in connection info string`.

## Write to PostgreSQL tables {#write-to-the-attached-database}

`INSERT`, `UPDATE` and `DELETE` change the tables of an attached database on the PostgreSQL server:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/write" />

`CREATE SCHEMA`, `CREATE TABLE` and `DROP TABLE` work on an attached database too, and create or drop the objects on the PostgreSQL server.

## Read one table with `postgres_scan` {#scan-a-single-table}

`postgres_scan` reads one table without attaching its database. It takes a connection string, a schema and a table name, and needs a superuser:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/scan_one_table" />

## Keep the connection with CREATE SERVER

A foreign server stores the connection in the catalog. It survives restarts, and `GRANT USAGE` on it lets other roles query it. Its name works like the name of an attached database:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/create_server" />

[CREATE SERVER](../../reference/sql/statements/create-server.md) describes its options and privileges.

## LIMIT queries on remote servers {#remote-servers}

A query that keeps a few rows of a large PostgreSQL table reads less data from a remote server. It reads the columns it sorts and filters by for every row, and its other columns only for the rows it keeps. This applies to these queries when they keep at most [`late_materialization_lookup_max_rows`](../../reference/settings.md#query-execution-and-the-optimizer) rows, 2048 by default:

- `ORDER BY ... LIMIT k`
- `LIMIT k` after a filter or an `OFFSET`
- `USING SAMPLE k ROWS`

`EXPLAIN` shows it as a `LOOKUP_JOIN` with `Key: ctid`. The rows come from the same snapshot as the rest of the query.

A server is local when the connection goes to a loopback address or a Unix socket, and remote otherwise. A query on a local server reads whole rows in one pass, and so does a query on a remote server in these cases:

- The table is a view, a foreign table, or a partitioned or inherited table.
- The attachment has `isolation_level 'read committed'`.

The `remote` option of `ATTACH` overrides the choice: `(TYPE postgres, remote true)` treats the server as remote, and `remote false` as local.

## Copy a PostgreSQL table once

`CREATE TABLE ... AS` copies the rows of a PostgreSQL table into a SereneDB table. The copy stays as it is when the PostgreSQL table changes later:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/copy_table" />

To keep the copy in sync with PostgreSQL, [subscribe to a publication](#subscribe-to-a-postgresql-publication) instead.

## Subscribe to a PostgreSQL publication

A subscription keeps SereneDB tables in sync with PostgreSQL tables. SereneDB copies the rows the tables hold when the subscription starts, then applies each change that commits on PostgreSQL.

The PostgreSQL server needs:

- `wal_level = logical` in its configuration. Changing it takes a restart of PostgreSQL.
- A publication with the tables to replicate.
- A user with the `REPLICATION` attribute and `SELECT` on those tables, for the subscription to connect as.

The first copy of the rows needs PostgreSQL 15 or later. On PostgreSQL, create a table and a publication for it:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/publication" />

In SereneDB, create a table with the same schema, name and column names, then the subscription. The column types must hold the published values, and the table may have more columns:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscribe" />

A change that commits on PostgreSQL after that, such as this row, arrives in the SereneDB table:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/new_row" />

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscribed_rows" />

A subscription belongs to the SereneDB database it is created in. Creating one needs the `pg_create_subscription` role and `CREATE` on that database. [CREATE SUBSCRIPTION](../../reference/sql/statements/create-subscription.md) describes its options, such as `copy_data` and `binary`.

## Keep a subscription running

`pg_subscription_rel` shows the state of each table of a subscription: `i` while it waits for its first copy, and `r` once SereneDB applies its changes:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscription_status" />

`pg_stat_subscription_stats` counts the errors of each subscription:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscription_errors" />

`pg_stat_subscription` shows the position of the last change each subscription received and applied, and when it last heard from PostgreSQL.

When a change fails to apply, for example on a duplicate key, SereneDB retries it every `wal_retrieve_retry_interval`, 5 seconds by default. With the `disable_on_error` option, the subscription is disabled instead. Fix the cause, then run `ALTER SUBSCRIPTION shop_sub ENABLE`. A superuser can skip the failed transaction with `ALTER SUBSCRIPTION ... SKIP`.

PostgreSQL doesn't replicate schema changes. To add a column, add it to the SereneDB table first, then to the PostgreSQL table. A change with a column the SereneDB table lacks fails to apply until the column is added there.

To replicate one more table, add it to the publication on PostgreSQL and create it in SereneDB. Then run `ALTER SUBSCRIPTION shop_sub REFRESH PUBLICATION`, which copies its rows.

SereneDB applies each PostgreSQL transaction once. After a restart, a subscription continues from the last change it applied. A server restored from a backup starts with its subscriptions disabled, see [Restoring from a backup](../../reference/sql/statements/create-subscription.md#restoring-from-a-backup).

While a subscription is disabled or can't connect, PostgreSQL keeps the WAL that the subscription's replication slot needs, and its disk use grows. Drop a subscription you no longer need. `DROP SUBSCRIPTION` also drops its replication slot on PostgreSQL:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/drop_subscription" />

## Detach a PostgreSQL database {#detach}

`DETACH` closes the connection and removes the attachment:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/detach" />

## See also

- [Query other databases](./index.md)
- [ATTACH and DETACH](../../reference/sql/statements/attach.md)
- [CREATE SERVER](../../reference/sql/statements/create-server.md)
- [CREATE SUBSCRIPTION](../../reference/sql/statements/create-subscription.md)
- [Move PostgreSQL full-text search to SereneDB](../../get-started/migration/postgresql-full-text-search.md)
