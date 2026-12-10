---
title: Query other databases
description: "Query and join tables of PostgreSQL, ClickHouse and DuckDB databases from SereneDB, and choose the way to connect that fits."
split: page
---

SereneDB reads and writes tables in PostgreSQL, ClickHouse and DuckDB databases, and joins them with its own tables in one query. The ways to connect differ in how long the connection lasts and in who can query the data.

## Ways to connect

| Way | What it does | How long it lasts | Who can query the data |
|---|---|---|---|
| [`ATTACH`](../../sql/statements/attach/index.md) | Opens another database as a catalog of SereneDB | Until `DETACH` or a restart of the server | Superusers |
| [`CREATE SERVER`](../../sql/statements/create_server/index.md) | Stores the connection in the catalog and opens the database as `ATTACH` does | Until `DROP SERVER`; SereneDB connects again after a restart | Roles with `USAGE` on the server |
| [`CREATE SUBSCRIPTION`](../../sql/statements/create_subscription/index.md) | Copies PostgreSQL tables into SereneDB tables and keeps applying their changes | Until `DROP SUBSCRIPTION`, across restarts | Roles with privileges on the SereneDB tables |
| Table functions | Read one table, or run one query in the other database | One query | Superusers; members of `pg_read_server_files` can also call `read_duckdb` |

Pick the way by what you need:

- To look at a database or to copy data once, use `ATTACH`.
- To let other roles query a database, or to keep the connection across restarts, use `CREATE SERVER`.
- To keep a copy of PostgreSQL tables in SereneDB that follows their changes, use `CREATE SUBSCRIPTION`.
- To read one table, or to run a query written in the other database's SQL, call a table function such as `postgres_scan`, `clickhouse_query` or `read_duckdb`.

## PostgreSQL

Attach a PostgreSQL database or create a `postgres_fdw` server to query and write its tables. `CREATE SUBSCRIPTION` keeps a copy of PostgreSQL tables in SereneDB. See [PostgreSQL](./postgresql.md).

## ClickHouse

Create a `clickhouse_fdw` server or attach a ClickHouse database to query, join and write its tables. `clickhouse_query` runs a query written in ClickHouse SQL. See [ClickHouse](./clickhouse.md).

## DuckDB database files

Attach a DuckDB database file to query and change its tables, or read one table with `read_duckdb`. A `duckdb_fdw` server keeps the file attached across restarts. See [DuckDB database files](./duckdb-files.md).

## Iceberg catalogs

A server with `iceberg_fdw` opens an Iceberg REST catalog, and you query its tables as `server.namespace.table`. [Iceberg catalog authentication](../../configuration/iceberg_authentication.md) shows how to create such a server.

## SereneDB databases

A server with `serenedb_fdw` opens a database from the server directory of another SereneDB server, read-only. See [Read-only SereneDB databases](../../sql/statements/create_server/index.md#read-only-serenedb-databases).
