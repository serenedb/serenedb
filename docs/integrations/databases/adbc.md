---
title: ADBC drivers
description: "Run a query in any database that has an ADBC driver and read the result in SereneDB with the adbc_query table function."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

ADBC (Arrow Database Connectivity) is an interface that database vendors and the Apache Arrow project implement as driver libraries. With a driver installed on the server, the `adbc_query` table function runs a query in that driver's database and returns the result as a table that you can filter, join and aggregate like any other.

SereneDB ships no drivers. Install the driver of your database on the machine that runs SereneDB, for example from the `adbc-driver-sqlite` or `adbc-driver-postgresql` Python package, each of which contains the driver library.

## Run a query through a driver

`adbc_query(driver, query)` takes the driver and the query text. The query is written in the SQL of the other database and runs there once.

<SqlLogicTest id="integrations/databases/adbc_adbc/query" />

The columns of the result are the columns of the query, with the types the driver reports.

Only superusers can call `adbc_query`, and the call fails when `enable_external_access` is off.

## Choose the driver

A driver given by name, such as `sqlite`, is the library `libadbc_driver_sqlite.so`. SereneDB looks for it in the directory named by the `SDB_ADBC_DRIVER_PATH` environment variable of the server, and then where the operating system looks for shared libraries.

A driver given with a `/` is the path of the library, and only that file is tried:

<SqlLogicTest id="integrations/databases/adbc_adbc/path" />

A driver is loaded the first time a query uses it and stays loaded until the server restarts. Naming another file of a loaded driver fails with an error that gives the loaded path. [`sdb_loaded_drivers()`](../../reference/system-catalogs/sdb-functions.md#sdb_loaded_drivers) lists the loaded drivers with the ADBC version each one speaks:

<SqlLogicTest id="integrations/databases/adbc_adbc/loaded_drivers" />

When no library is found, the error lists each file that was tried and why it failed. A library that is not an ADBC driver, or that speaks neither ADBC 1.1.0 nor 1.0.0, is rejected with an error that names the file.

## Driver options

| Parameter | Type | Meaning |
|---|---|---|
| `uri` | `VARCHAR` | The database to connect to, in the form the driver documents. The same as the `uri` option. |
| `options` | `MAP(VARCHAR, VARCHAR)` | Options passed to the driver before it connects, such as credentials. Each driver documents its own. |

<SqlLogicTest id="integrations/databases/adbc_adbc/options" />

## Limits

- Filters, projections and limits of the outer query are applied in SereneDB to the rows the query returns. Put them in the query text to have the other database apply them.
- `ATTACH` and `CREATE SERVER` don't take an ADBC driver.
