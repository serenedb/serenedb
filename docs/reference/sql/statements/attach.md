---
redirect_from:
    - /docs/sql/statements/attach
    - /docs/sql/statements/attach/duckdb
    - /docs/cookbook/file_formats/read_duckdb
title: ATTACH AND DETACH
description: "Attach a PostgreSQL or ClickHouse database with ATTACH, query its tables as catalog.schema.table, and close it with DETACH."
split: headings
sidebar_position: 5
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './attach.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`ATTACH` opens a whole database while the server runs, and `DETACH` closes it again. The tables of an attached database can be read, written and joined with your local tables in one query. An attached database is a catalog like any other, and its tables are named `catalog.schema.table`.

These pages cover each kind of database:

- [PostgreSQL](../../../integrations/databases/postgresql.md): attach an external PostgreSQL database with a connection string.
- [ClickHouse](../../../integrations/databases/clickhouse.md): attach a ClickHouse database with `TYPE clickhouse`.

An attachment belongs to the server, whichever session made it: every superuser session, in every database, sees it until `DETACH` or a restart of the server. Roles without `SUPERUSER` can't reach it, and for them its tables don't exist. `ATTACH` and `DETACH` require a superuser. For a **persistent** attachment, use [`CREATE SERVER`](./create-server.md), which connects to the same [types of databases](#attach-syntax). Its attachment survives a restart, has an owner and is guarded by `USAGE` privileges.

## `ATTACH`

`ATTACH` adds a database to the catalog, to read from and write to. With it, SereneDB works with several databases at once and copies data between them.

### `ATTACH` Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

The `TYPE` option says what kind of database to attach. A connection string can say it with a `postgres:` prefix instead. Without either, `ATTACH` fails with `DuckDB database files are not supported`. The kinds are:

- A **connection string**, such as `host=… port=…`, attaches an external [PostgreSQL database](../../../integrations/databases/postgresql.md) with `TYPE postgres`, or a [ClickHouse database](../../../integrations/databases/clickhouse.md) with `TYPE clickhouse`.
- A **warehouse** name attaches an Iceberg REST catalog with `TYPE iceberg`, the catalog's `URI`, and a secret with its credentials: `ATTACH 'lake' AS ice (TYPE iceberg, URI 'https://catalog.example.com', SECRET catalog_oauth)`. [Iceberg Catalog Authentication](../../../data/formats/iceberg.md) shows how to create the secret, and describes the other options.
- The **server directory** of another SereneDB server attaches one of its databases with `TYPE serenedb` and `READ_ONLY`: `ATTACH '/mnt/snapshots/shop' AS archive (TYPE serenedb, READ_ONLY, DATABASE 'shop')`. Without `DATABASE`, it attaches the database `postgres`. Only a read-only attach is possible. [Read-only SereneDB databases](./create-server.md#read-only-serenedb-databases) describes what such a database serves and which directories it accepts.

`ATTACH` opens a database for reading and writing by default. With `READ_ONLY`, the database can only be read, and a write to it fails.

With `IF NOT EXISTS`, `ATTACH` does nothing when the alias is already taken. With `OR REPLACE`, it detaches the database attached under that alias and attaches the given one in its place. Without either, a taken alias fails with `database with name "..." already exists`, and so does `OR REPLACE` over one of the server's own databases, such as `postgres` or one created with [`CREATE DATABASE`](./create-database.md).

`AS` gives the database its alias. Without `AS`, the alias is the last part of the attached path, up to its first dot: `/mnt/snapshots/shop` attaches as `shop`. A connection string such as `host=127.0.0.1 port=5432` attaches as `host=127`, so give a connection string an alias.

In a transaction, `ATTACH` takes effect at once, also for other sessions. When the transaction rolls back, the database is detached again, and after `OR REPLACE` the database it replaced is back. SereneDB closes the replaced database when the transaction commits. If another session has detached the new database and attached one of its own under the alias, a rollback leaves that one in place and closes the replaced database, as a commit does.

An attachment created with `ATTACH TO NEW TEMPORARY EXTERNAL RESOURCE` owns its resource. `DETACH`, rolling back the attachment and committing a replacement call the resource's destroy function. If the transaction has used the attachment, SereneDB calls the function when the transaction ends, after closing its connections to the resource. A failure of that function is a warning in the server log and doesn't change the outcome of the transaction; `DETACH` outside such a transaction reports it as an error. An attachment to an existing resource leaves the resource intact.

## `DETACH`

`DETACH` closes an attached database and releases the locks held on it, such as the lock a read-only SereneDB database holds on its server directory. It refuses a database created with [`CREATE DATABASE`](./create-database.md), with `cannot detach database "...", use DROP DATABASE`: `DROP DATABASE` removes such a database.

### `DETACH` Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

The default database of the session can't be detached: `DETACH` fails with `Cannot detach database "..." because it is the default database`. Switch to another database with the [`USE` statement](./use.md) first, here one created for the purpose:

<SqlLogicTest id="reference/sql/statements/attach/example_021" />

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

Make `db22.public` the default:

<SqlLogicTest id="reference/sql/statements/attach/example_027" />

Make `db22.my_schema` the default:

<SqlLogicTest id="reference/sql/statements/attach/example_028" />

### Resolving Conflicts

A name with one qualifier can mean a database or a schema, as long as only one of the two exists. For example:

<SqlLogicTest id="reference/sql/statements/attach/example_029" />

`db22.tbl` names the database `db22`, so this creates `db22.public.tbl`:

<SqlLogicTest id="reference/sql/statements/attach/example_030" />

`my_schema.tbl` names the schema, so this creates `my_schema.tbl` in the current database:

<SqlLogicTest id="reference/sql/statements/attach/example_031" />

When the current database has a schema with the same name as a database, the qualifier means the schema, and a table of the database needs its fully qualified name. Here a schema `db22` exists, so `db22.tbl2` is created in it:

<SqlLogicTest id="reference/sql/statements/attach/example_032" />

### Changing the Catalog Search Path

The `search_path` setting changes the search path. Its value is a comma-separated list of the schemas to search, and an entry can name a schema of another database. This example searches two databases, each with a table:

<SqlLogicTest id="reference/sql/statements/attach/example_033" />

Their fully qualified names reach the tables:

<SqlLogicTest id="reference/sql/statements/attach/example_034" />

With both databases on the search path, the table names alone reach them as well:

<SqlLogicTest id="reference/sql/statements/attach/example_035" />

## Transactional Semantics

A transaction that uses attached databases runs a transaction of its own in each of them. By default, that transaction starts when a statement first refers to the database.

With [`immediate_transaction_mode`](../../settings.md#session-and-postgresql-compatibility) set to `on`, `BEGIN` connects to every attached database at once. The setting holds for the whole server, also when a session changes it with `SET`. An attached PostgreSQL database still starts its transaction at the first statement that uses it.

A transaction can read from several attached databases, but it can write to only one of them. A write to a second one fails with `a single transaction can only write to a single attached database`. The databases of the server itself count as one: a transaction can write to several of them, and their changes commit together.

The rule exists because SereneDB can't commit to several attached databases atomically: each one commits on its own. With a single attached database written, every transaction stays atomic.
