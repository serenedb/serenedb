---
title: ADBC drivers
description: "Query, join and write the tables of any database that has an ADBC driver: attach it, or run a query in it with read_adbc."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

ADBC (Arrow Database Connectivity) is an interface that database vendors and the Apache Arrow project implement as driver libraries. With a driver installed on the server, SereneDB attaches the driver's database and reads and writes its tables, or runs a query there and returns the result as a table that you can filter, join and aggregate like any other.

SereneDB ships no drivers. Install the driver of your database on the machine that runs SereneDB, for example from the `adbc-driver-sqlite` or `adbc-driver-postgresql` Python package, each of which contains the driver library. Several drivers can be in use at once, and one query can read from the databases of different drivers.

Only superusers can attach an ADBC database and call the ADBC functions, and they fail when `enable_external_access` is off.

## Name the database

Every ADBC function, and `ATTACH`, takes a uri. The part of the uri before the first `:` names the driver:

| Uri | Driver | What the driver receives |
|---|---|---|
| `postgresql://user@host:5432/shop` | `postgresql` | The whole uri. |
| `sqlite:games.sqlite` | `sqlite` | `games.sqlite`, the part after the driver's name. |
| `sqlite:file:/var/data/games.sqlite` | `sqlite` | `file:/var/data/games.sqlite`. |

A uri whose driver name is followed by `/` goes to the driver whole, any other uri goes without the name. Each driver documents the uris it takes.

## Run a query

`read_adbc(uri, query)` runs a query written in the SQL of the other database, once, and returns its rows. The columns of the result are the columns of the query, with the types the driver reports.

<SqlLogicTest id="integrations/databases/adbc_adbc/read" />

`adbc_execute(uri, query)` runs a statement that returns no rows, such as DDL, and returns one row once the statement has run:

<SqlLogicTest id="integrations/databases/adbc_adbc/execute" />

Filters, projections and limits around `read_adbc` are applied in SereneDB to the rows the query returns. Put them in the query text to have the other database apply them.

## Attach a database

`ATTACH ... (TYPE adbc)` makes the other database a database of the session:

<SqlLogicTest id="integrations/databases/adbc_adbc/attach" />

Its tables are read like local ones. Only the columns a query uses are asked for, filters are applied in SereneDB:

<SqlLogicTest id="integrations/databases/adbc_adbc/attach_read" />

`INSERT`, `CREATE TABLE`, `CREATE TABLE AS` and `DROP TABLE` write to the other database:

<SqlLogicTest id="integrations/databases/adbc_adbc/attach_write" />

A database without schemas, such as SQLite's, shows its tables in the schema `main`. In a database with schemas a table is `database.schema.table`, and a name without a schema is looked up in the schema the connection is in.

| `ATTACH` option | Meaning |
|---|---|
| `DRIVER` | The driver, when the uri does not name it. See [Choose the driver](#choose-the-driver). |
| `ENTRYPOINT` | The driver's entry point, when its library does not use a standard one. |
| `DELIMITER` | The two characters the other database quotes names with. `""` by default, `[]` for SQL Server. |
| Any other option | Passed to the driver before it connects, such as `username` or `password`. Each driver documents its own. |

The columns of a table are read the first time the table is used. After the other database changes a table's columns, `adbc_clear_cache()` makes every attached ADBC database read them again:

<SqlLogicTest id="integrations/databases/adbc_adbc/clear_cache" />

An attached database keeps up to `adbc_connection_pool_size` connections open between statements. The setting applies to databases attached after it is set.

## Choose the driver

A driver given by name, such as `sqlite`, is the library `libadbc_driver_sqlite.so`, or `libsqlite.so` when there is none. SereneDB looks for it in this order:

1. The directories listed in the `ADBC_DRIVER_PATH` environment variable of the server, separated by `:`.
2. The ADBC driver directory of the user that runs the server, `$XDG_CONFIG_HOME/adbc/drivers` or `~/.config/adbc/drivers`.
3. The ADBC driver directory of the system, `/etc/adbc/drivers`.
4. Where the operating system looks for shared libraries.

The `driver` parameter names the driver when the uri does not. A driver given with a `/` is the path of the library, and only that file is tried:

<SqlLogicTest id="integrations/databases/adbc_adbc/path" />

A library finds its ADBC functions through an entry point. The standard names are tried: the one made from the library's file name (`AdbcDriverSqliteInit` for `libadbc_driver_sqlite.so`), then `AdbcDriverInit`. A library with another entry point, such as DuckDB's, needs the `entrypoint` parameter:

<SqlLogicTest id="integrations/databases/adbc_adbc/entrypoint" />

| Parameter | Type | Meaning |
|---|---|---|
| `driver` | `VARCHAR` | The driver's name or the path of its library. |
| `entrypoint` | `VARCHAR` | The driver's entry point. |
| `options` | `MAP(VARCHAR, VARCHAR)` | Options passed to the driver before it connects, such as credentials. Each driver documents its own. |

`read_adbc` and `adbc_execute` take these parameters after the uri and the query.

## Loaded drivers

A driver is loaded the first time a statement uses it and stays loaded until the server restarts. `adbc_load_driver(driver)` loads one ahead of that and returns the file it came from and the ADBC version it speaks. It takes the `entrypoint` parameter too.

<SqlLogicTest id="integrations/databases/adbc_adbc/load_driver" />

A driver that was loaded from one file is used for every later statement that names the driver, also by its name alone. Naming another file of a loaded driver fails with an error that gives the loaded path. [`sdb_loaded_drivers()`](../../reference/system-catalogs/sdb-functions.md#sdb_loaded_drivers) lists the loaded drivers:

<SqlLogicTest id="integrations/databases/adbc_adbc/loaded_drivers" />

When no library is found, the error lists each file that was tried and why it failed. A library that is not an ADBC driver, or that speaks neither ADBC 1.1.0 nor 1.0.0, is rejected with an error that names the file.

## Limits

- Every statement the driver runs commits on its own: a transaction in SereneDB does not span the other database, and `ROLLBACK` does not undo what was written there.
- `UPDATE`, `DELETE`, `MERGE`, `ALTER`, views, indexes and schemas of an attached ADBC database are not supported. `adbc_execute` runs them in the other database's SQL.
- `INSERT ... RETURNING` and `ON CONFLICT` are not supported.
- Filters are not sent to the other database for an attached table.
- ADBC connection profiles (`profile://` uris) and driver manifests (`.toml` files in the driver directories) are not read.
- A driver that types a column by the values it holds, as SQLite's does, reports the columns of an empty table as `BIGINT`. A table created through SereneDB keeps the types it was created with.
- `CREATE SERVER` does not take an ADBC driver.
