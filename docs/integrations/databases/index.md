---
title: Query other databases
description: "Query and join tables of PostgreSQL and ClickHouse databases and Iceberg catalogs from SereneDB, and choose the way to connect that fits."
split: page
---

SereneDB reads and writes tables in PostgreSQL and ClickHouse databases, and joins them with its own tables in one query. The ways to connect differ in how long the connection lasts and in who can query the data.

[Zero-ETL search](https://serenedb.com/use-cases/zero-etl-search) shows how to search the tables of these databases in place, with an index over a view.

## Ways to connect

| Way | What it does | How long it lasts | Who can query the data |
|---|---|---|---|
| [`ATTACH`](../../reference/sql/statements/attach.md) | Opens another database in the session that runs it | Until `DETACH` or the end of the session | That session, of a superuser |
| [`CREATE SERVER`](../../reference/sql/statements/create-server.md) | Stores the connection in the catalog and opens the database for every session | Until `DROP SERVER`, across restarts | Roles with `USAGE` on the server |
| [`CREATE SUBSCRIPTION`](../../reference/sql/statements/create-subscription.md) | Copies PostgreSQL tables into SereneDB tables and keeps applying their changes | Until `DROP SUBSCRIPTION`, across restarts | Roles with privileges on the SereneDB tables |
| Table functions | Read one table, or run one query in the other database | One query | Superusers |

Pick the way by what you need:

- To look at a database or to copy data once, use `ATTACH`.
- To let other roles query a database, or to keep the connection across restarts, use `CREATE SERVER`.
- To keep a copy of PostgreSQL tables in SereneDB that follows their changes, use `CREATE SUBSCRIPTION`.
- To read one table, or to run a query written in the other database's SQL, call a table function such as `postgres_scan`, `clickhouse_query` or `adbc_query`.

## PostgreSQL

Attach a PostgreSQL database or create a `postgres_fdw` server to query and write its tables. `CREATE SUBSCRIPTION` keeps a copy of PostgreSQL tables in SereneDB. See [PostgreSQL](./postgresql.md).

## ClickHouse

Create a `clickhouse_fdw` server or attach a ClickHouse database to query, join and write its tables. `clickhouse_query` runs a query written in ClickHouse SQL. See [ClickHouse](./clickhouse.md).

## Databases with an ADBC driver

Attach any database whose ADBC driver is installed on the server, or create an `adbc_fdw` server, to query, join and write its tables. `adbc_query` runs a query written in that database's SQL. See [ADBC drivers](./adbc.md).

## Iceberg catalogs

A server with `iceberg_fdw` opens an Iceberg REST catalog, and you query its tables as `server.namespace.table`. [Iceberg catalog authentication](../../data/formats/iceberg.md) shows how to create such a server.

## SereneDB databases

A server with `serenedb_fdw` opens a database from the server directory of another SereneDB server, read-only. See [Read-only SereneDB databases](../../reference/sql/statements/create-server.md#read-only-serenedb-databases).

## MySQL and SQLite

SereneDB doesn't connect to MySQL databases or open SQLite files. `ATTACH ... (TYPE mysql)` and `ATTACH ... (TYPE sqlite)` fail with an error such as `foreign-data wrapper "mysql_fdw" does not exist`, and `sqlite_scan` doesn't exist. Export their tables to CSV or Parquet files and [load the files](../../data/index.md#query-and-load-files).
