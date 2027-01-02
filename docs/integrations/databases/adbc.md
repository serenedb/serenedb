---
title: "Query any database that has an ADBC driver"
sidebar_label: ADBC drivers
description: "Query, join and write the tables of any database that has an ADBC driver, through ATTACH, a foreign server or the adbc_query table function."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

ADBC (Arrow Database Connectivity) is an interface that database vendors and the Apache Arrow project implement as driver libraries. With a driver installed on the machine that runs SereneDB, the driver's database appears as an attached database or a foreign server: each of its schemas is a schema, so a table is named `server.schema.table`. You can query its tables, join them with SereneDB tables and with tables of other drivers, and write to them.

SereneDB ships no drivers. Install the driver of your database on the server, for example from the `adbc-driver-sqlite` or `adbc-driver-postgresql` Python package, each of which contains the driver library. Several drivers can be in use at once.

A driver is code that runs inside the SereneDB server, so only a superuser can attach an ADBC database, own an `adbc_fdw` server or call the ADBC functions, and all of them fail when `enable_external_access` is off.

## Attach a database

`ATTACH` with `TYPE adbc` takes a URI. The attachment belongs to the session that made it and lasts until `DETACH` or the end of the session.

<SqlLogicTest id="integrations/databases/adbc_adbc/attach" />

The part of the URI before the first `:` names the driver:

| URI | Driver | What the driver receives |
|---|---|---|
| `postgresql://user@host:5432/shop` | `postgresql` | The whole URI |
| `sqlite:games.sqlite` | `sqlite` | `games.sqlite`, the part after the driver's name |
| `sqlite:file:/var/data/games.sqlite` | `sqlite` | `file:/var/data/games.sqlite` |

A URI whose driver name is followed by `/` goes to the driver whole, any other URI goes without the name. With the `driver` option the URI goes to the driver as it is written. Each driver documents the URIs it takes.

`CREATE TABLE`, `CREATE TABLE AS`, `ALTER TABLE`, `DROP TABLE`, `CREATE SCHEMA`, `DROP SCHEMA` and `INSERT` write to the other database:

<SqlLogicTest id="integrations/databases/adbc_adbc/write" />

Its tables are read like local ones. Only the columns a query uses are asked for, and filters, sorting and limits are applied in SereneDB:

<SqlLogicTest id="integrations/databases/adbc_adbc/read" />

A database without schemas, such as SQLite's, shows its tables in the schema `main`. After `USE server`, a table name without a schema means the schema of the `schema` option.

With `READ_ONLY`, statements that change the attached database fail with `server "games" is read-only`.

## Create an ADBC server

A foreign server stores the connection in the catalog, for all sessions and databases and across restarts. It takes the options of `ATTACH`:

<SqlLogicTest id="integrations/databases/adbc_adbc/create_server" />

Other roles query through the server once they have `USAGE` on it. See [CREATE SERVER](../../reference/sql/statements/create-server.md).

## ADBC connection options

| Option | Default | Meaning |
|---|---|---|
| `uri` | | The URI of the database. `ATTACH` takes it as its first argument |
| `driver` | the name in the URI | The driver's name or the path of its library, see [Choose the driver](#choose-the-driver) |
| `entrypoint` | the standard names | The driver's entry point, when its library does not use a standard one |
| `username` | | Passed to the driver as its `username` option. Also accepted as `user` |
| `password` | | Passed to the driver as its `password` option |
| `path` | | Passed to the driver as its `path` option, which DuckDB reads its database file from |
| `options` | | A `MAP(VARCHAR, VARCHAR)` of any other options the driver takes before it connects. Each driver documents its own |
| `schema` | `main` | The schema that table names without a schema mean after `USE server` |
| `max_connections` | 1.5 times the CPU cores, between 4 and 32 | How many connections to the database SereneDB keeps open between statements |
| `secret` | the unnamed `adbc` secret, if there is one | The name of a secret of type `adbc` that gives `uri`, `username` and `password` when they are left out |
| `read_only` | `false` | Refuses statements that change the other database |
| `max_staleness` | no limit | How old the columns of a table may be before SereneDB reads them again, such as `10 minutes` |

SereneDB reads the columns of a table the first time the table is used. After the other database changes a table's columns, `sdb_clear_server_cache()` makes every server read them again, and `sdb_clear_server_cache('games')` only the one named.

## Run a query in the other database

`adbc_query(server, sql)` runs a query written in the SQL of the other database and returns its rows. The columns of the result are the columns of the query, with the types the driver reports. Only the columns the outer query uses are asked for.

<SqlLogicTest id="integrations/databases/adbc_adbc/query" />

`adbc_execute(server, sql)` runs a statement that returns no rows, such as DDL, `UPDATE` or `DELETE`, and returns the number of rows it changed, `0` when the driver does not report one:

<SqlLogicTest id="integrations/databases/adbc_adbc/execute" />

`adbc_scan(server, schema, table)` reads one table.

The first argument of the three functions is the name of an attached database or of a foreign server, or a connection string: a URI that contains `://`, or a list of `key=value` pairs of the [connection options](#adbc-connection-options) separated by spaces.

<SqlLogicTest id="integrations/databases/adbc_adbc/scan" />

## Choose the driver

A driver given by name, such as `sqlite`, is the library `libadbc_driver_sqlite.so`, or `libsqlite.so` when there is none. SereneDB looks for it in this order:

1. The files and directories listed in the `ADBC_DRIVER_PATH` environment variable of the server, separated by `:`.
2. The ADBC driver directory of the user that runs the server, `$XDG_CONFIG_HOME/adbc/drivers` or `~/.config/adbc/drivers`.
3. The ADBC driver directory of the system, `/etc/adbc/drivers`.
4. Where the operating system looks for shared libraries.

A driver given with a `/` is the path of the library, and only that file is tried.

A library finds its ADBC functions through an entry point. The standard names are tried: the one made from the library's file name (`AdbcDriverSqliteInit` for `libadbc_driver_sqlite.so`), then `AdbcDriverInit`. A library with another entry point, such as DuckDB's, needs the `entrypoint` option:

<SqlLogicTest id="integrations/databases/adbc_adbc/entrypoint" />

## Loaded drivers

A driver is loaded the first time a statement uses it and stays loaded until the server restarts. `sdb_load_adbc_driver(driver)` loads one ahead of that and returns the file it came from and the ADBC version it speaks. It takes `entrypoint` as a named argument.

<SqlLogicTest id="integrations/databases/adbc_adbc/load_driver" />

A driver that was loaded from one file is used for every later statement that names the driver, also by its name alone. Naming another file of a loaded driver fails with an error that gives the loaded path. [`sdb_loaded_drivers()`](../../reference/system-catalogs/sdb-functions.md#sdb_loaded_drivers) lists the loaded drivers:

<SqlLogicTest id="integrations/databases/adbc_adbc/loaded_drivers" />

When no library is found, the error lists each file that was tried and why it failed. A library that is not an ADBC driver, or that speaks neither ADBC 1.1.0 nor 1.0.0, is rejected with an error that names the file.

## Limits

- Every statement the driver runs commits on its own: a transaction in SereneDB does not span the other database, and `ROLLBACK` does not undo what was written there.
- `UPDATE`, `DELETE` and `MERGE` on a table of an ADBC server fail with `cannot update or delete rows`. `adbc_execute` runs them in the other database's SQL.
- `INSERT ... RETURNING` and `ON CONFLICT` are not supported.
- Filters, sorting and limits are not sent to the other database for a table. Put them in the text of an `adbc_query` to have the other database apply them.
- DDL is written in standard SQL with the types `BOOLEAN`, `SMALLINT`, `INTEGER`, `BIGINT`, `REAL`, `DOUBLE PRECISION`, `DECIMAL`, `TEXT`, `BLOB`, `DATE`, `TIME` and `TIMESTAMP`. A column of another type is created as `TEXT`, and a database that lacks one of these types refuses the statement.
- ADBC connection profiles (`profile://` URIs) and driver manifests (`.toml` files in the driver directories) are not read.
- A driver that types a column by the values it holds, as SQLite's does, reports the columns of an empty table as `BIGINT`. A table created through SereneDB keeps the types it was created with until the server restarts.
