---
redirect_from:
    - /docs/what-makes-serenedb-different
title: What is SereneDB
description: "Learn what SereneDB is for, what it guarantees and where its limits are."
sidebar_position: 1
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB is a database for search and analytics. It speaks the PostgreSQL wire protocol and SQL, so `psql`, PostgreSQL drivers and SQL tools connect to it.

It is for applications that search the same data they analyze, such as product catalogs, logs or support tickets. A search and an aggregation over the rows it finds run as one SQL statement on one server. With an inverted index on the `body` column of a `tickets` table, this statement finds the tickets that mention a refund and counts them by product:

<SqlLogicTest id="get-started/overview/search_and_count" />

## What it does

- **Search:** an [inverted index](../search/index.md) on a table serves full-text search ranked by BM25, vector search over embeddings and geospatial search. One index can hold columns of all three kinds, and one query can combine them, as [hybrid search](../search/hybrid-search.md) does.
- **Analytics:** analytical queries over tables run in parallel on every CPU core of the machine. The same SQL reads Parquet, CSV and JSON files without loading them first. The files can be on local disk, on a web server or in [object storage](../data/object-storage/index.md).
- **Observability:** the server stores OpenTelemetry logs, traces and metrics in tables that answer search and SQL, and a job can move older rows to S3. See [Observability](../observability/index.md).
- **HTTP APIs:** besides the PostgreSQL protocol, the server can answer a part of the [Elasticsearch REST API](../integrations/elasticsearch-api.md), an [MCP endpoint](../reference/http-apis/mcp.md) for AI agents and [OpenTelemetry](../observability/opentelemetry.md) exports.

The server is one program, `serened`, with no other service to run beside it.

[Benchmarks](../resources/benchmarks.md) compares its search speed with Lucene and Tantivy, and measures search and analytics queries over up to a billion log rows.

## Guarantees

- **Transactions:** statements run in transactions with snapshot isolation, `REPEATABLE READ` by default or `READ COMMITTED` on request. Writers do not wait for each other: when two transactions change the same row, the first to commit wins, and the other fails with `could not serialize access due to concurrent update`. [Isolation level](../reference/sql/statements/transactions.md#isolation-level) has the details.
- **Visibility:** a committed row is visible to every snapshot taken after the commit, through the table and through every inverted index on it, so a search finds the row as soon as its transaction commits. A transaction finds its own rows before it commits, in searches too. See [Visibility](../search/visibility-and-maintenance.md#visibility).
- **Durability:** when `COMMIT` returns, the transaction is in the write-ahead log, and the server keeps it through a crash or a restart. With [`fsync_mode`](../reference/settings.md#storage-and-checkpointing) set to `NONE`, a crash of the operating system or the machine can corrupt the database. See [Durability](../search/visibility-and-maintenance.md#durability).

## Limitations

- SereneDB follows PostgreSQL's SQL and differs from it in places. [SQL support](../reference/postgresql-compatibility/sql.md) lists the statements that fail to parse, such as `SAVEPOINT` and `SELECT ... FOR UPDATE`, and the [behavioral differences](../reference/postgresql-compatibility/sql.md#behavioral-differences-from-postgresql). Functions in `LANGUAGE plpgsql` are not supported.
- `SERIALIZABLE` is not supported. Without savepoints, a statement that fails aborts its whole transaction.
- [Limits](../reference/limits.md) lists the largest sizes SereneDB accepts, such as 32767 columns in a result and 65535 parameters in a statement.
- A `SET GLOBAL` value lasts until the server stops, and there is no `ALTER SYSTEM`. [Configure the server](../operate/configure.md#what-a-restart-keeps) shows what a restart keeps.
- Release binaries run on 64-bit Linux. On macOS and Windows, run SereneDB in [Docker](./install/docker.md).

## Next steps

- [Quick start](./quick-start.md): install SereneDB, load a dataset and search it.
- [Installation](./install/index.md): the ways to install SereneDB, and what the machine needs.
- [Connect](./connect.md): connection strings, TLS and connection pools.
