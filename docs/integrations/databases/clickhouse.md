---
title: "Query ClickHouse tables from SereneDB"
sidebar_label: ClickHouse
description: "Query, join and write ClickHouse tables from SereneDB through a foreign server or ATTACH, and see which parts of a query run in ClickHouse."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB connects to ClickHouse over its HTTP interface. Each ClickHouse database appears as a schema, so a table is named `server.database.table`, where `server` is the name of a foreign server or of an attached database. You can query ClickHouse tables, join them with SereneDB tables and write to them.

The examples read the ClickHouse table `shop.widgets`.

## Create a ClickHouse server

A foreign server stores the connection in the catalog, for all sessions and databases and across restarts. SereneDB connects to ClickHouse when you create the server and when a query uses it.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/create_server" />

`CREATE SERVER` fails when SereneDB can't connect to ClickHouse.

Only a superuser can own a `clickhouse_fdw` server. Other roles query through the server once they have `USAGE` on it. A query by a role without `USAGE` fails as if the server's tables didn't exist. See [Privileges](../../reference/sql/statements/create-server.md#privileges).

[`ALTER SERVER`](../../reference/sql/statements/create-server.md#alter-server) changes the options of a server.

## Attach a ClickHouse database

`ATTACH` with `TYPE clickhouse` opens the same connection without storing it. The attachment belongs to the session that made it: other sessions don't see it, and it lasts until `DETACH` or the end of the session. Only superusers can attach a database.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/attach" />

The connection string can also be a URI:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/attach_uri" />

With `READ_ONLY`, statements that change the attached database fail with `server "ch" is read-only`.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/read_only" />

## ClickHouse connection options

A connection string is a list of `key=value` pairs separated by spaces, such as `host=localhost port=8123`. Put a value that contains a space in single quotes. `ATTACH` takes the same keys in the parentheses after it, and a server in its `OPTIONS`. A key that is given twice fails with `option "<key>" provided more than once`.

| Option | Also accepted as | Default | Meaning |
|---|---|---|---|
| `host` | `hostname` | | Host name or address of the ClickHouse server |
| `port` | | `8123`, or `8443` with `secure` | HTTP port of the ClickHouse server |
| `user` | `username` | `default` | ClickHouse user |
| `password` | `passwd` | empty | Password of the user |
| `database` | `dbname` | `default` | Database that table names without a schema mean after `USE server` |
| `secure` | `ssl` | `false` | `true`, `1`, `yes` or `on` connects with TLS; the server certificate is checked as `enable_curl_server_cert_verification` and `ca_cert_file` say |
| `compression` | | `lz4` | Compression of the rows that SereneDB and ClickHouse exchange, in both directions: `none`, `zstd` or `lz4` |
| `uri` | | | A [URI](#clickhouse-uri) with these values. An option beside it wins |
| `secret` | | the unnamed `clickhouse` secret, if there is one | The name of a [secret](#clickhouse-secrets) that gives the options left out |
| `read_only` | | `false` | Refuses statements that change ClickHouse |
| `binary_as_blob` | | `false` | Reads `String` and `FixedString` columns as `BLOB`, see [ClickHouse data types](#clickhouse-data-types) |
| `max_staleness` | | no limit | How old the columns of a table may be before SereneDB reads them again, such as `10 minutes` |

An unknown key fails with `invalid option "<key>"`.

Requests to ClickHouse keep their connections open for the next request the way every HTTP request does, following `http_keep_alive`, `http_connect_timeout_ms`, `http_retries` and `http_proxy`. They have no read timeout, so `ch_statement_timeout_millis` and [`statement_timeout`](../../reference/settings.md#session-and-postgresql-compatibility) are what bounds a long query. A scan of a MergeTree table of more than half a million rows, without a pushed `ORDER BY` or `LIMIT`, reads ranges of the table's first primary-key column in parallel, one request each, a range per 262,144 rows and at most `threads` ranges.

<a id="clickhouse-uri"></a>

A URI has the form `clickhouse://user:password@host:port/database`. Other options follow a `?`, joined with `&`, such as `?compression=zstd`. The scheme `clickhouses://` turns on `secure`.

## ClickHouse secrets

A `clickhouse` secret holds the connection options, or a `uri` that gives all of them. `ATTACH` and `CREATE SERVER` use the secret that their `secret` option names:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/secret" />

The unnamed `clickhouse` secret fills in every option that a server or an `ATTACH` without `SECRET` leaves out, also one with a URI. The secret of a server has to be persistent, since other sessions use the server too. See [ClickHouse secrets](../../data/object-storage/credentials.md#clickhouse-secrets).

## Query ClickHouse tables

Query a ClickHouse table like any other table:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/query" />

A query can join ClickHouse tables with SereneDB tables:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/join_local" />

`clickhouse_query` runs a query written in ClickHouse SQL and returns its result. Its first argument is the name of a server or an attached database, or a connection string. Only superusers can call it.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/clickhouse_query" />

SereneDB keeps the columns of a ClickHouse table from the first query that uses it. A query that names a column added in ClickHouse later still finds it. When the type of a column has changed, the first query that uses the column fails, and the next one reads the new type. `CALL sdb_clear_server_cache('analytics')` makes SereneDB read the columns of all tables of a server again, and with the option `max_staleness` it does so when they are older than that. See [Changes on the remote](../../reference/sql/statements/create-server.md#changes-on-the-remote).

## What runs in ClickHouse

SereneDB sends ClickHouse the columns a query reads and the `WHERE` conditions it can translate. The rest of the query runs in SereneDB on the rows that ClickHouse returns.

These conditions run in ClickHouse:

- an equality or range comparison of a column with a constant, such as `name = 'gadget'` or `price < 5`
- an `IN` list of constants, such as `id IN (1, 3)`
- such conditions joined with `AND`

Conditions such as an `OR` across two columns or `IS NULL` run in SereneDB. So do all conditions on columns of these ClickHouse types:

- `Float32` and `Float64`
- `Date`, `Date32`, `DateTime` and `DateTime64`
- `UUID`
- `Enum8`, `Enum16`, `IPv4`, `IPv6` and `JSON`
- types that the table in [ClickHouse data types](#clickhouse-data-types) doesn't list, such as `Int256`
- arrays, maps and tuples that contain one of these types

A condition that runs in SereneDB gives the same result. ClickHouse then sends more rows to SereneDB.

An `ORDER BY` on columns of the table and a `LIMIT` with its `OFFSET` also run in ClickHouse. They run in SereneDB when a condition of the query runs there, and above a `GROUP BY` or `DISTINCT`. `EXPLAIN` shows them as `Pushed Order` and `Pushed Limit` in the scan of the table.

Joins, `GROUP BY` and aggregates run in SereneDB. To run them in ClickHouse, use `clickhouse_query`.

With `ch_experimental_filter_pushdown` set to `false`, all conditions run in SereneDB. With `ch_order_pushdown` set to `false`, `ORDER BY` and `LIMIT` do. See [Database connectors](../../reference/settings.md#database-connectors).

## ClickHouse query log

The `ClickHouseQueryLog` log type records each statement that SereneDB sends to ClickHouse, failed ones included. Turn it on with the `memory` log storage and read it with `sdb_logs_parsed`:

<SqlLogicTest id="integrations/databases/clickhouse_query_log_chscan/query_log" hideResult />

Each row holds a statement in `query` and a duration in milliseconds in `duration_ms`. The row for the query on `widgets` shows the `WHERE` condition that ClickHouse received. An `INSERT` is logged as `INSERT INTO <table> (<n> rows)`.

Logging settings apply to the whole server. Until `CALL enable_logging(storage = 'stdout')` switches back, the server log holds only this log type, in memory. Only superusers can call `enable_logging` and read the log. See [Logging](../../operate/logging.md).

## ClickHouse data types

SereneDB reads ClickHouse columns as these types:

| ClickHouse type | SereneDB type |
|---|---|
| `Int8`, `Int16`, `Int32`, `Int64`, `Int128` | `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT` |
| `UInt8`, `UInt16`, `UInt32`, `UInt64`, `UInt128` | `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `UHUGEINT` |
| `Float32`, `Float64` | `FLOAT`, `DOUBLE` |
| `Decimal(P, S)` with `P` up to 38 | `DECIMAL(P, S)` |
| `Bool` | `BOOLEAN` |
| `String`, `FixedString(N)` | `VARCHAR` |
| `Date`, `Date32` | `DATE` |
| `DateTime`, `DateTime64` | `TIMESTAMP` |
| `UUID` | `UUID` |
| `Enum8`, `Enum16` | `VARCHAR` with the label of the value |
| `IPv4`, `IPv6`, `JSON` | `VARCHAR` |
| `Array(T)` | [`LIST`](../../reference/sql/types/arrays-and-lists.md) |
| `Map(K, V)` | [`MAP`](../../reference/sql/types/map.md) |
| `Tuple(...)` | [`STRUCT`](../../reference/sql/types/struct-and-row.md) |
| `Nullable(T)`, `LowCardinality(T)` | the type that `T` maps to |

Columns of other types, such as `Int256` or a `Decimal` with a precision above 38, are read as `VARCHAR` with the text of each value.

With the option `binary_as_blob` of the server or `ATTACH`, columns of type `String` or `FixedString(N)` are read as `BLOB`. Other columns keep their type, so a `Nullable(String)` column stays `VARCHAR`. Without the option, a `String` value that isn't valid UTF-8 fails the query with `Invalid string encoding found in Arrow data`.

## Write to ClickHouse tables

Create ClickHouse tables and change their rows with the usual statements:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/write" />

These statements work on ClickHouse tables:

- `CREATE TABLE`, also with `AS SELECT`
- `INSERT`, also with `ON CONFLICT`, and `COPY ... FROM`
- `UPDATE`, `DELETE` and `MERGE INTO`
- `ALTER TABLE` to rename the table, to add, rename or drop a column, and to change the type or the default of a column
- `COMMENT ON` a table or a column
- `TRUNCATE` and `DROP TABLE`

`CREATE SCHEMA` and `DROP SCHEMA` create and drop a ClickHouse database.

`CREATE TABLE` creates a `MergeTree` table ordered by its `PRIMARY KEY` columns, or by `tuple()` when it has no primary key. `SORTED BY` gives it another `ORDER BY`, and `PARTITIONED BY` a `PARTITION BY`. Columns in the primary key or declared `NOT NULL` are created without `Nullable`. The other columns are created as `Nullable`, except `LIST`, `STRUCT` and `MAP` columns. A `DEFAULT` that is a constant is passed on to ClickHouse as its value, and any other `DEFAULT` as it is written, for ClickHouse to compute. `CHECK` constraints and generated columns are created in ClickHouse too. `UNIQUE` and `FOREIGN KEY` are refused with `cannot create this constraint on server "..."`.

`CREATE TABLE` maps SereneDB types to these ClickHouse types, and fails on a column of any other type:

| SereneDB type | ClickHouse type |
|---|---|
| `BOOLEAN` | `Bool` |
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT` | `Int8`, `Int16`, `Int32`, `Int64`, `Int128` |
| `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `UHUGEINT` | `UInt8`, `UInt16`, `UInt32`, `UInt64`, `UInt128` |
| `FLOAT`, `DOUBLE` | `Float32`, `Float64` |
| `DECIMAL(P, S)` | `Decimal(P, S)` |
| `VARCHAR`, `BLOB` | `String` |
| `DATE` | `Date32` |
| `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP`, `TIMESTAMP_NS` | `DateTime64(0)`, `DateTime64(3)`, `DateTime64(6)`, `DateTime64(9)` |
| `UUID` | `UUID` |
| `ENUM` | `Enum8` with up to 127 values, `Enum16` with more |
| `LIST` | `Array` |
| `STRUCT` | `Tuple` with named fields |
| `MAP` | `Map` |

ClickHouse fills in the columns that an `INSERT`, `COPY`, `MERGE` or `INSERT … ON CONFLICT` leaves out, and those given as `DEFAULT`, also in `UPDATE … SET c = DEFAULT`: with the column's `DEFAULT` expression, or with the default value of its type when it has none. An explicit `NULL` in a `Nullable` column stays `NULL`. A `MATERIALIZED` or `ALIAS` column takes no value: leave it out or give `DEFAULT`.

A default that is an expression, not a constant, is known only to ClickHouse, and so is the value for a column that isn't `Nullable` and has no `DEFAULT`. In a `VALUES` list, `DEFAULT` for such a column must be in every row or in none. When the `INSERT` leaves the column out, `ON CONFLICT DO UPDATE` can read `excluded.c` only as `SET c = excluded.c`. `ON CONFLICT` checks a key only if the `INSERT` gives each of its columns a value or their default is a constant. If the default of a left-out key column is an expression, the row counts as new; if the column has no `DEFAULT`, the statement fails.

`UPDATE` and `DELETE`, also as part of `MERGE INTO` or `ON CONFLICT DO UPDATE`, need a primary key on one column of an integer type that fits in `BIGINT`, such as `id BIGINT PRIMARY KEY` above. For a table created in ClickHouse, its ClickHouse primary key counts. Without such a key, they fail with `cannot update or delete rows of "<database>.<table>" on server "<server>"`.

ClickHouse doesn't keep primary keys unique, so an `INSERT` can add several rows with the same key. An `UPDATE` or `DELETE` that touches a key shared by several rows fails and changes nothing.

Each statement changes ClickHouse as it runs, and `ROLLBACK` doesn't undo the change. One transaction can't write to both ClickHouse and another database, SereneDB tables included. `RETURNING` is not supported.

`CREATE VIEW` in a ClickHouse schema creates the view in ClickHouse, and ClickHouse runs its query. The query can read only tables of the same server. ClickHouse has no operator that divides integers without a remainder, so `/` is refused there and in a `DEFAULT`: call `"intDiv"(a, b)` for integers or `divide(a, b)` for other numbers. `DROP VIEW` drops it.

SereneDB can't create indexes, sequences, types or functions in ClickHouse. To search ClickHouse data, build an inverted index on a SereneDB view over the table, as [External databases](../../search/files-and-data-lakes.md#external-databases) shows.

`clickhouse_execute` runs any other statement in ClickHouse. It takes the name of a server or an attached database, or a connection string, and the statement. Only superusers can call it.

## See also

- [Query other databases](./index.md)
- [`CREATE SERVER`](../../reference/sql/statements/create-server.md)
- [`ATTACH` and `DETACH`](../../reference/sql/statements/attach.md)
- [Secrets](../../data/object-storage/credentials.md#clickhouse-secrets)
- [Logging](../../operate/logging.md)
- [Database connector settings](../../reference/settings.md#database-connectors)
