---
redirect_from:
    - /docs/cookbook/meta/list_tables
    - /docs/sql/statements/show
    - /docs/guides/meta/list_tables
    - /docs/preview/guides/meta/list_tables
    - /docs/stable/guides/meta/list_tables
title: "SHOW: list tables and read settings"
sidebar_label: SHOW
description: "List tables, schemas and databases with SHOW, and read the value of one setting or of all of them."
sidebar_position: 39
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`SHOW` looks into the database: it lists tables, schemas and databases, and returns the values of settings.

Only a superuser may run `SHOW TABLES`, `SHOW ALL TABLES`, `SHOW SCHEMAS` and `SHOW DATABASES`; for other roles they fail with `permission denied`. Other roles find the tables and schemas they may see in `pg_catalog` and [`information_schema`](../../system-catalogs/information-schema.md).

## `SHOW`

A name after `SHOW` is read as a setting, even if a table of that name exists: `SHOW <name>` shows the setting `<name>` (see [Session variables](#session-variables)). To see the columns of a table, use [`DESCRIBE TABLE <name>`](describe.md).

`SHOW` on its own does the same as `SHOW ALL TABLES`.

## `SHOW TABLES`

`SHOW TABLES` lists the tables of the current schema in the current database:

<SqlLogicTest id="reference/sql/statements/show/list_tables_001" />

`SHOW ALL TABLES` lists the tables of every schema of every attached database, with the names and types of their columns:

<SqlLogicTest id="reference/sql/statements/show/list_tables_002" />

`SHOW TABLES FROM <database>` lists the tables of another attached database, from all of its schemas:

<SqlLogicTest id="reference/sql/statements/show/list_tables_003" />

`SHOW TABLES FROM <database>.<schema>` narrows the list to one schema:

<SqlLogicTest id="reference/sql/statements/show/list_tables_004" />

A single name always means a database. To list a schema of the current database, write the database in front of it.

A table of a fresh database, listed with `SHOW TABLES`:

<SqlLogicTest id="reference/sql/statements/show/example_004" />

To get the columns of one table, use [`DESCRIBE`](describe.md).

## `SHOW DATABASES`

`SHOW DATABASES` lists the databases, the [foreign servers](create-server.md) and what the session attached with [`ATTACH`](attach.md):

<SqlLogicTest id="reference/sql/statements/show/example_001" />

## `SHOW SCHEMAS`

`SHOW SCHEMAS` lists the schemas of every database:

<SqlLogicTest id="reference/sql/statements/show/example_003" />

Each row pairs a database with one of its schemas; the `current` column marks the default schema, set via the [`USE`](use.md) statement.

## Session variables

`SHOW <variable>` displays the current value of a session variable:

<SqlLogicTest id="reference/sql/statements/show/example_005" />

`SHOW ALL` displays every variable with its value and description:

<SqlLogicTest id="reference/sql/statements/show/example_006" />

## Check the version

`SHOW server_version` returns the PostgreSQL version the server reports to clients:

<SqlLogicTest id="reference/sql/statements/show/server_version" />

`SELECT version()` adds the SereneDB release:

<SqlLogicTest id="reference/sql/statements/show/version" />

[Check the version](../../../resources/releases/versioning.md#check-the-version) shows how to check it from the command line.

## See also

- [DESCRIBE](describe.md) returns the columns of a table or query.
- [SET](set.md) changes a session variable.
- The [`information_schema`](../../system-catalogs/information-schema.md) views and the [`pg_catalog`](../../system-catalogs/pg-catalog.md) tables describe the tables, schemas and databases too. Many of the [PostgreSQL system catalog tables](https://www.postgresql.org/docs/18/catalogs.html) are there.
