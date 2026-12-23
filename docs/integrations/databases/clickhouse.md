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

A foreign server stores the connection in the catalog. SereneDB connects to ClickHouse when you create the server and again each time SereneDB starts.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/create_server" />

`CREATE SERVER` fails when SereneDB can't connect to ClickHouse.

Only a superuser can own a `clickhouse_fdw` server. Other roles query through the server once they have `USAGE` on it. A query by a role without `USAGE` fails as if the server's tables didn't exist. See [Privileges](../../reference/sql/statements/create-server.md#privileges).

To change the options of a server, drop it with `DROP SERVER` and create it again.

## Attach a ClickHouse database

`ATTACH` with `TYPE clickhouse` opens the same connection without storing it. The attachment lasts until `DETACH` or a restart of the server. Only superusers can attach a database and query it.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/attach" />

The connection string can also be a URI:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/attach_uri" />

With `READ_ONLY`, statements that change the attached database fail with an error such as `Cannot execute statement of type "INSERT" on database "ch" which is attached in read-only mode!`.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/read_only" />

## ClickHouse connection options

A connection string is a list of `key=value` pairs separated by spaces, such as `host=localhost port=8123`. Put a value that contains a space in single quotes. A server takes the same keys in its `OPTIONS`.

| Option | Also accepted as | Default | Meaning |
|---|---|---|---|
| `host` | `hostname` | | Host name or address of the ClickHouse server |
| `port` | | `8123`, or `8443` with `secure` | HTTP port of the ClickHouse server |
| `user` | `username` | `default` | ClickHouse user |
| `password` | `passwd` | empty | Password of the user |
| `database` | `dbname`, `db` | `default` | Database whose tables you can also name as `server.table` |
| `secure` | `ssl` | `false` | `true`, `1`, `yes` or `on` connects with TLS; the server certificate is checked as `enable_curl_server_cert_verification` and `ca_cert_file` say |
| `compression` | | `lz4` | Compression of the rows that SereneDB and ClickHouse exchange, in both directions: `none`, `zstd` or `lz4` |

An unknown key fails with `Unrecognized ClickHouse connection option "<key>"`.

Requests to ClickHouse keep their connections open for the next request the way every HTTP request does, following `http_keep_alive`, `http_connect_timeout_ms`, `http_retries` and `http_proxy`. They have no read timeout, so `ch_statement_timeout_millis` is what bounds a long query. A scan of a MergeTree table of more than half a million rows, without a pushed `ORDER BY` or `LIMIT`, reads ranges of the table's first primary-key column in parallel, one request each, a range per 262,144 rows and at most `threads` ranges. An attached database remembers which of its ClickHouse databases exist, like the tables it has read, until `clickhouse_clear_cache()`.

A URI has the form `clickhouse://user:password@host:port/database`. Other options follow a `?`, joined with `&`, such as `?compression=zstd`. The scheme `clickhouses://` turns on `secure`.

## ClickHouse secrets

A `clickhouse` secret holds the connection options, or a `uri` that gives all of them. `ATTACH` uses the secret that its `SECRET` option names:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/secret" />

The unnamed `clickhouse` secret fills in every option that a server or an `ATTACH` without `SECRET` leaves out. A connection string in URI form takes no options from a secret. A foreign server can't name a secret in its `OPTIONS`. See [ClickHouse secrets](../../data/object-storage/credentials.md#clickhouse-secrets).

## Query ClickHouse tables

Query a ClickHouse table like any other table:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/query" />

A query can join ClickHouse tables with SereneDB tables:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/join_local" />

`clickhouse_query` runs a query written in ClickHouse SQL and returns its result. Its first argument is the name of a server or an attached database, or a connection string. Only superusers can call it.

<SqlLogicTest id="integrations/databases/clickhouse_chscan/clickhouse_query" />

### Changes of a table in ClickHouse {#remote-changes}

SereneDB keeps the columns of a ClickHouse table from the first query that uses it. After an `ALTER TABLE` on the ClickHouse server:

- **A column with another type:** the first query that reads the column fails with SQLSTATE `40001` and the message `the type of column "price" of "orders" changed`. Repeat the query to get the values in the new type. This includes another scale of a `Decimal`, a new label of an `Enum` and a changed type inside an `Array`, `Tuple` or `Map`. The same goes for the result columns of `clickhouse_query`. An `UPDATE` that sets the column fails in the same way and changes nothing.
- **A dropped or renamed column:** the first statement that names the column fails with the error of ClickHouse. The next one knows the columns the table has.
- **An added column:** a query that names it finds it. `SELECT *` leaves it out until `CALL clickhouse_clear_cache()`, which makes SereneDB read the columns of all ClickHouse tables again. Only superusers can call it.

A query cannot tell a number column from one that was turned into a `Date`, `DateTime`, `IPv4` or `Enum` of the same size: it goes on showing the number until `CALL clickhouse_clear_cache()`.

An `INSERT` does not notice a changed type: it sends its values in the types SereneDB knows, and ClickHouse converts them. A `DATE` ends up as a number of days in a column that is now a `String`, and as a time on January 1, 1970 in one that is now a `DateTime`. Call `clickhouse_clear_cache()` before you insert into a table whose columns have changed their types. When ClickHouse refuses a value, the `INSERT` fails and the next one knows the new types.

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

A `LIMIT` also runs in ClickHouse, together with its `OFFSET` and with an `ORDER BY` on columns of the table. It runs in SereneDB when the query has a `WHERE` condition on the table, `GROUP BY` or `DISTINCT`. `EXPLAIN` shows them as `Pushed Order` and `Pushed Limit` in the scan of the table.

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

With the setting `ch_binary_as_blob` on, columns of type `String` or `FixedString(N)` are read as `BLOB`. Other columns keep their type, so a `Nullable(String)` column stays `VARCHAR`. Without the setting, a `String` value that isn't valid UTF-8 fails the query with `ClickHouse String value contains invalid UTF-8; set ch_binary_as_blob=true to read String columns as BLOB`.

## Write to ClickHouse tables

Create ClickHouse tables and change their rows with the usual statements:

<SqlLogicTest id="integrations/databases/clickhouse_chscan/write" />

These statements work on ClickHouse tables:

- `CREATE TABLE`, also with `AS SELECT`
- `INSERT`, also with `ON CONFLICT`, and `COPY ... FROM`
- `UPDATE`, `DELETE` and `MERGE INTO`
- `ALTER TABLE` to rename the table or to add, rename or drop a column
- `DROP TABLE`

`CREATE TABLE` creates a `MergeTree` table ordered by its `PRIMARY KEY` columns, or by `tuple()` when it has no primary key. Columns in the primary key or declared `NOT NULL` are created without `Nullable`. The other columns are created as `Nullable`, except `LIST`, `STRUCT` and `MAP` columns. Constant `DEFAULT` values are passed on to ClickHouse.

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

`UPDATE` and `DELETE`, also as part of `MERGE INTO` or `ON CONFLICT DO UPDATE`, need a primary key on one column of an integer type that fits in `BIGINT`, such as `id BIGINT PRIMARY KEY` above. For a table created in ClickHouse, its ClickHouse primary key counts. Without such a key, they fail with an error such as `Cannot UPDATE ClickHouse table "<table>": it has no single integer PRIMARY KEY to use as a row identifier`.

ClickHouse doesn't keep primary keys unique, so an `INSERT` can add several rows with the same key. An `UPDATE` or `DELETE` that touches a key shared by several rows fails and changes nothing.

Each statement changes ClickHouse as it runs, and `ROLLBACK` doesn't undo the change. One transaction can't write to both ClickHouse and another database, SereneDB tables included. `RETURNING` is not supported.

`CREATE VIEW` in a ClickHouse schema creates the view in ClickHouse, and ClickHouse runs its query. The query can read only tables of the same server. Drop such a view with `DROP TABLE`.

SereneDB can't create indexes, sequences, types or functions in ClickHouse. To search ClickHouse data, build an inverted index on a SereneDB view over the table, as [External databases](../../search/files-and-data-lakes.md#external-databases) shows.

`clickhouse_execute` runs any other statement in ClickHouse. It takes a connection string and the statement, and only superusers can call it.

## See also

- [Query other databases](./index.md)
- [`CREATE SERVER`](../../reference/sql/statements/create-server.md)
- [`ATTACH` and `DETACH`](../../reference/sql/statements/attach.md)
- [Secrets](../../data/object-storage/credentials.md#clickhouse-secrets)
- [Logging](../../operate/logging.md)
- [Database connector settings](../../reference/settings.md#database-connectors)
