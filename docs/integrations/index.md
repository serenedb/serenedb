---
redirect_from:
    - /docs/clients
title: "Integrations: drivers, SQL clients and tools"
sidebar_label: Integrations
description: "Connect to SereneDB with PostgreSQL drivers, SQL clients and tools, query other databases from SereneDB, and see which driver versions are tested."
sidebar_position: 7
split: page
---

# Integrations: drivers, SQL clients and tools

SereneDB speaks the PostgreSQL protocol, so PostgreSQL drivers, SQL clients and tools connect to it as they do to PostgreSQL. These pages show how to connect each of them, and how SereneDB queries other databases.

<a id="programming-languages"></a>

## Drivers

Each guide shows how to install the driver, the connection string, a first query with its output, and what differs from PostgreSQL. The tested versions ran each guide's example against SereneDB 26.12.1.

Support is Partial where an everyday call of the driver fails and the guide shows what to use instead, such as `dbWriteTable` in RPostgres. `SAVEPOINT`, `LISTEN`, `NOTIFY` and `DECLARE ... CURSOR` are not supported with any driver: each guide says what that means for its driver.

| Language | Driver | Tested version | Support | Guide |
|---|---|---|---|---|
| Python | psycopg 3 | 3.3.10 or later | Full | [Python](./drivers/python.md) |
| Python | psycopg2 | 2.9.13 or later | Full | [Python](./drivers/python.md) |
| Java | JDBC | 42.7.15 | Full | [Java](./drivers/java.md) |
| JavaScript | node-postgres | 8.23.1 | Full | [JavaScript](./drivers/javascript.md) |
| Go | pgx | 5.13.0 | Full | [Go](./drivers/go.md) |
| Go | lib/pq | 1.12.3 | Full | [Go](./drivers/go.md#using-libpq) |
| C++ | libpqxx | 7.10.0 | Full | [C++](./drivers/cpp.md) |
| C# | Npgsql | 8.0.4 on .NET 8, 11.0.0 on .NET 10 | Full | [C#](./drivers/csharp.md) |
| Rust | tokio-postgres | 0.7.19 | Full | [Rust](./drivers/rust.md) |
| PHP | PDO_PGSQL | PHP 8.5.4 on Ubuntu 26.04 | Full | [PHP](./drivers/php.md) |
| Ruby | pg | 1.7.1 or later | Full | [Ruby](./drivers/ruby.md) |
| R | RPostgres | 1.5.0 | Partial | [R](./drivers/r.md#differences-from-postgresql) |

<a id="tools"></a>

## SQL clients

DBeaver and DataGrip are Partial because with auto-commit off both set savepoints, which SereneDB does not support. Their guides show what to do instead.

| Client | Version | Support | Guide |
|---|---|---|---|
| psql | any | Full | [psql](./sql-clients/psql.md) |
| `serenedb psql` | included in `serenedb` | Full | [serenedb psql](../reference/cli/serenedb-psql.md) |
| `serenedb shell` | included in `serenedb` | Full | [serenedb shell](../reference/cli/serenedb-shell.md) |
| DBeaver | 24.2.2 | Partial | [DBeaver](./sql-clients/dbeaver.md#known-limits) |
| DataGrip | 2024.2.2 | Partial | [DataGrip](./sql-clients/datagrip.md#known-limits) |

The `serenedb` binary includes two command-line clients: [`serenedb psql`](../reference/cli/serenedb-psql.md) connects to a running server, and [`serenedb shell`](../reference/cli/serenedb-shell.md) runs SQL locally without a server.

## Databases

SereneDB queries the tables of other databases and joins them with its own. [Query other databases](./databases/index.md) compares the ways to connect, and each database has its own page:

- [PostgreSQL](./databases/postgresql.md): attach a database, subscribe to a publication, or copy a table once.
- [PostgreSQL extension](./databases/pg-serenedb.md): run PostgreSQL's analytical queries, text search and vector search in SereneDB.
- [ClickHouse](./databases/clickhouse.md): query, join and write ClickHouse tables through a foreign server or `ATTACH`.

<a id="apps"></a>
<a id="frameworks--integrations"></a>

## AI tools

- [AI coding agents](./coding-agents.md): give Claude Code, Cursor and other agents the SereneDB docs and a server to run SQL on.
- [LangChain](./langchain/index.md): `langchain-serenedb`, [a vector store for LangChain](https://serenedb.com/blog/langchain-vector-database) in Python. It stores embeddings, filters by metadata and combines BM25 with vector retrieval.
- [Serene Docs Search](./serene-docs-search.mdx): self-hosted full-text, hybrid and AI-assisted search over your documentation.

<a id="elasticsearch-clients"></a>

## Search and observability tools

- [Elasticsearch API](./elasticsearch-api.md): Elasticsearch clients and tools connect over HTTP to the part of the Elasticsearch REST API that SereneDB serves. Support is partial. The guide's example runs with versions 8.19 and 9.5 of the Python `elasticsearch` client.
- [Grafana](./grafana.md): dashboards from SereneDB tables through Grafana's PostgreSQL data source. Support for Grafana 10.4.2 is partial.
- [OpenTelemetry Collector](../observability/opentelemetry-collector.md): send traces, metrics and logs to SereneDB.

## Connection parameters

PostgreSQL connections require a user name. If the startup packet omits the database name or sends an empty one, SereneDB connects to the database named after that user. An explicit database name takes precedence. [Connect](../get-started/connect.md) shows how clients write these settings in a connection string.

Any other parameter in the startup packet, such as `search_path`, `TimeZone` or `role`, is applied as if the session ran `SET` with the user's privileges, after the user's [role defaults](../reference/sql/statements/alter-role.md). A parameter the user may not set, such as a `role` the user cannot `SET ROLE` to, refuses the connection. The `options` parameter takes PostgreSQL's `-c name=value` and `--name=value` arguments, applied the same way before the other parameters.

## Reading a result a page at a time

Inside a transaction, a client can fetch a result a page at a time: a portal executed with a row limit, as JDBC's `setFetchSize` and asyncpg's cursors do. Several such results can be open on one connection, and other statements can run between two pages without changing the rows still to come.

SereneDB computes a page when it is asked for, and the rest of the result only when another statement runs on the connection first. That rest is then kept until it is read or the transaction ends, on disk if it is large. Close a large result that is not read to its end before running the next statement, so that its remaining rows are not computed. A statement that changes data, such as `INSERT ... RETURNING`, runs to its end at its first page.

A result of the unnamed portal is not kept: the next statement closes it, and executing it again fails with SQLSTATE `34000`.
