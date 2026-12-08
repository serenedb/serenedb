---
title: PostgreSQL
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB can attach an entire PostgreSQL database — no extra setup required. Provide a [PostgreSQL connection string](https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING) and the `TYPE postgres` option, and every table in the PostgreSQL database becomes queryable as if it were a regular SereneDB catalog — so you can join live PostgreSQL rows against your local search and analytics in a single query. For the general `ATTACH` and `DETACH` syntax, see [ATTACH AND DETACH](./index.md).

<DocCallout type="tip">
This works with any PostgreSQL-compatible database, not just PostgreSQL itself. Because SereneDB speaks the PostgreSQL wire protocol, you can also attach another SereneDB instance the same way — point the connection string at it and query its tables alongside your local data.
</DocCallout>

Attach a PostgreSQL database using a connection string:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_001" />

Query a table from the attached database using its fully qualified name:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_002" />

Attach a PostgreSQL database in read only mode:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_003" />

Detach the PostgreSQL database:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_004" />

Once attached, the PostgreSQL database behaves like any other catalog: its tables can be read, written and joined against your local data.

## Connection string

The connection string is a list of `{key}={value}` arguments or a URI such as `postgresql://user@host:5432/dbname`. The most common arguments are:

| Name       | Description                          | Default        |
| ---------- | ------------------------------------ | -------------- |
| `host`     | Name of host to connect to           | `localhost`    |
| `hostaddr` | Host IP address                      | `localhost`    |
| `port`     | Port number                          | `5432`         |
| `user`     | PostgreSQL user name                 | [OS user name] |
| `password` | PostgreSQL password                  |                |
| `dbname`   | Database name                        | [user]         |
| `passfile` | Name of file passwords are stored in | `~/.pgpass`    |

The [other parameters of libpq](https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-PARAMKEYWORDS), such as `sslmode` or `connect_timeout`, work too. PostgreSQL shows the connections under the application name `serenedb` unless `application_name` says otherwise.

## Connection options

The same parameters can be options of `ATTACH`. `sdb_databases()` shows the connection string as its `path` and the options as its `options`, but never the passwords among the options (`password`, `sslpassword`, `oauth_client_secret`), and error messages show only the connection string, so a password belongs in the options or in a secret:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/connection_options" hideResult />

They can also come from a [secret](../../../configuration/secrets_manager.md) of type `postgres`, named by the `SECRET` option. Without that option, the secret created without a name is used when there is one:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/secret" hideResult />

When a parameter is given in several places, the connection string wins over the options of `ATTACH`, and those win over the secret. A secret with a `URI` describes the whole connection by itself: the connection string must be empty, and neither the secret nor `ATTACH` can give other parameters.

## Remote servers

A query that keeps only some rows of a PostgreSQL table — `ORDER BY … LIMIT k`, a `LIMIT k` after a filter or an `OFFSET`, or `USING SAMPLE k ROWS`, with `k` up to [`late_materialization_lookup_max_rows`](../../../configuration/overview.md#query-execution-and-the-optimizer) — reads the columns it sorts and filters by for every row, and its other columns only for the rows it keeps, found by their `ctid` (a `LOOKUP_JOIN` with `Key: ctid` in the plan). This is done only for a remote server; a local server sends the whole rows in one pass.

A server is local when the connection goes to a loopback address or through a unix socket. The `remote` option of `ATTACH` overrides that: `ATTACH '…' AS pg (TYPE postgres, remote true)` treats the server as remote, `remote false` as local.

The rows are read again only from a plain table — not a view, a foreign table, or a partitioned or inherited table — on an attachment whose `isolation_level` is not `READ COMMITTED`, and they come from the same snapshot as the rest of the query.
