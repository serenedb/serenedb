---
redirect_from:
    - /docs/sql/statements/attach
    - /docs/sql/statements/attach/duckdb
    - /docs/cookbook/file_formats/read_duckdb
title: ATTACH AND DETACH
description: "Attach a PostgreSQL or ClickHouse database with ATTACH, query its tables as database.schema.table, and close it with DETACH."
split: headings
sidebar_position: 5
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './attach.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`ATTACH` opens a whole database for the session, and `DETACH` closes it again. The tables of an attached database can be read, written and joined with your local tables in one query. Its tables are named `database.schema.table`, where `database` is the name that `ATTACH` gave it.

These pages cover each kind of database:

- [PostgreSQL](../../../integrations/databases/postgresql.md): attach an external PostgreSQL database with a connection string.
- [ClickHouse](../../../integrations/databases/clickhouse.md): attach a ClickHouse database with `TYPE clickhouse`.

An attachment belongs to the session that made it, as a temporary table does. Other sessions don't see it, those of the same application, of a connection pool and of the HTTP APIs included, and it is gone when the session ends or runs [`DISCARD TEMP`](./discard.md) or `DISCARD ALL`. `ATTACH` and `DETACH` require a superuser. For a database that several sessions, jobs or stored views use, make a server with [`CREATE SERVER`](./create-server.md), which connects to the same [types of databases](#attach-syntax). A server stays after a restart, has an owner and is guarded by `USAGE` privileges.

## `ATTACH`

`ATTACH` adds a database to the session, to read from and write to. With it, SereneDB works with several databases at once and copies data between them.

### `ATTACH` Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

The `TYPE` option says what kind of database to attach. A connection string can say it with a `postgres:` prefix instead. The kinds are:

- A **connection string**, such as `host=… port=…`, attaches an external [PostgreSQL database](../../../integrations/databases/postgresql.md) with `TYPE postgres`, or a [ClickHouse database](../../../integrations/databases/clickhouse.md) with `TYPE clickhouse`.
- A **warehouse** name attaches an Iceberg REST catalog with `TYPE iceberg`, the catalog's `URI`, and a secret with its credentials: `ATTACH 'lake' AS ice (TYPE iceberg, URI 'https://catalog.example.com', SECRET catalog_oauth)`. [Iceberg Catalog Authentication](../../../data/formats/iceberg.md) shows how to create the secret, and describes the other options.
- The **server directory** of another SereneDB server attaches one of its databases with `TYPE serenedb` and `READ_ONLY`: `ATTACH '/mnt/snapshots/shop' AS archive (TYPE serenedb, READ_ONLY, DATABASE 'shop')`. Without `DATABASE`, it attaches the database `postgres`. Only a read-only attach is possible. [Read-only SereneDB databases](./create-server.md#read-only-serenedb-databases) describes what such a database serves and which directories it accepts.
- `':memory:'` or an empty path, without `TYPE`, makes an empty **temporary database** of the session: `ATTACH ':memory:' AS scratch`. Its tables are kept in memory, and in `temp_directory` when they don't fit.

Anything else fails with `cannot tell what "..." is`.

The options of the connection can stand in the connection string or in the parentheses, where they have the same names: `ATTACH 'host=pg.internal' AS shop (TYPE postgres, dbname 'shop')`. An option that stands in both places fails with `option "..." provided more than once`. The pages above list the options of each type.

`ATTACH` opens a database for reading and writing by default. With `READ_ONLY`, the database can only be read, and a write to it fails. A connection is made at once, so a wrong password or host is an error of `ATTACH`.

`AS` gives the database its name in the session. With `IF NOT EXISTS`, `ATTACH` does nothing when the session has attached something under that name already. With `OR REPLACE`, the given database takes its place, which has to be of the same type. Without either, a taken name fails with `server "..." already exists`.

A database or a server that everybody sees can have the same name. `ATTACH` then says so with the notice `"..." of this session hides the database "..."`, and the name means the attachment until it is detached.

`ATTACH` and `DETACH` belong to their transaction: a rollback undoes them.

A secret that a connection needs is found among the [secrets](../../../data/object-storage/credentials.md#persistent-secrets) of the session and the persistent ones.

## `DETACH`

`DETACH` closes an attached database and releases the locks held on it, such as the lock a read-only SereneDB database holds on its server directory. It takes only what the session attached itself. Everything else fails with `"..." is not attached to this session`, and [`DROP DATABASE`](./create-database.md#dropping-a-database) and [`DROP SERVER`](./create-server.md) remove databases and servers of the instance.

### `DETACH` Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

The current database of the session can't be detached: `DETACH` fails with `cannot detach the currently open database`. Switch to another one with the [`USE` statement](./use.md) first, here one created for the purpose:

<SqlLogicTest id="reference/sql/statements/attach/example_021" />

Neither can a database that a temporary view, function or trigger of the session reads: drop that object first.

## Name Qualification

The fully qualified name of an object in the catalog has three parts: the _catalog_, the _schema_ and the _name_ of the object. That holds for every database, created or attached, whatever its type. For example:

Create the database `db22`:

<SqlLogicTest id="reference/sql/statements/attach/example_022" />

Create the schema `my_schema` in the database `db22`:

<SqlLogicTest id="reference/sql/statements/attach/example_023" />

Create the table `my_table` in the schema `my_schema`:

<SqlLogicTest id="reference/sql/statements/attach/example_024" />

Refer to the column `col` of the table `my_table`:

<SqlLogicTest id="reference/sql/statements/attach/example_025" />

A name often doesn't need all three parts. SereneDB looks up a shorter name in the schemas of the _search path_. By default the search path is `"$user", public`, as in PostgreSQL: a schema named after the current role, when one exists, and then `public`, both in the current database. The temporary schema of the session comes first, and the system schema `pg_catalog` is searched too.

Database names follow the rules for [identifiers, and for database names in particular](../identifiers-and-keywords.md#database-names).

### Default Database and Schema

A table created with an unqualified name goes into the default schema of the default database. The default database is the one the session connected to. The default schema is `public`, or the schema named after the current role when one exists.

Create the table `my_table` in the default database:

<SqlLogicTest id="reference/sql/statements/attach/example_026" />

### Changing the Default Database and Schema

The `USE` statement changes the default database and schema, and sets the search path to that schema.

Make `db22` the default:

<SqlLogicTest id="reference/sql/statements/attach/example_027" />

Make `db22.my_schema` the default:

<SqlLogicTest id="reference/sql/statements/attach/example_028" />

<a id="resolving-conflicts"></a>

### Names with two parts

The first part of a name with two parts is always a schema of the current database:

<SqlLogicTest id="reference/sql/statements/attach/example_029" />

`my_schema.tbl` is created in the current database:

<SqlLogicTest id="reference/sql/statements/attach/example_031" />

It is never a database, so a table of another database needs its fully qualified name:

<SqlLogicTest id="reference/sql/statements/attach/example_030" />

A database and a schema of the current database can have the same name, and both can be reached: `db22.tbl2` is in the schema, `db22.public.tbl2` in the database.

<SqlLogicTest id="reference/sql/statements/attach/example_032" />

`pg_temp.` in front of the name of a database or server means the one of the session: `pg_temp.db22.public.tbl2`.

### Changing the Catalog Search Path

The `search_path` setting changes the search path. Its value is a comma-separated list of the schemas to search, and an entry can name a schema of another database. This example searches two databases, each with a table:

<SqlLogicTest id="reference/sql/statements/attach/example_033" />

Their fully qualified names reach the tables:

<SqlLogicTest id="reference/sql/statements/attach/example_034" />

With both databases on the search path, the table names alone reach them as well:

<SqlLogicTest id="reference/sql/statements/attach/example_035" />

## Transactional Semantics

A transaction that uses attached databases runs a transaction of its own in each of them. That transaction starts when a statement first refers to the database.

A transaction can read from several attached databases, but it can write to only one of them. A write to a second one fails with `cannot write to two servers in one transaction`. The databases of the server itself count as one: a transaction can write to several of them, and their changes commit together.

The rule exists because SereneDB can't commit to several attached databases atomically: each one commits on its own. With a single attached database written, every transaction stays atomic.
