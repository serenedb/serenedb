---
redirect_from:
    - /docs/sql/statements/create_schema
title: "CREATE SCHEMA: group tables into schemas"
sidebar_label: CREATE SCHEMA
description: "CREATE SCHEMA adds a schema, a named group of tables and views, to a database. Examples cover IF NOT EXISTS, AUTHORIZATION, search_path and GRANT USAGE."
split: headings
sidebar_position: 15
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A schema is a named group of tables, views, functions and other objects inside a database. `CREATE SCHEMA` adds one. Write the schema's name and a dot in front of a table's name to create the table there:

<SqlLogicTest id="reference/sql/statements/create-schema/create" />

Every database starts with the schema `public`, which holds the objects created without a schema name.

## Syntax

```sql
CREATE SCHEMA [ IF NOT EXISTS ] name [ AUTHORIZATION role ]
CREATE SCHEMA [ IF NOT EXISTS ] AUTHORIZATION role
CREATE OR REPLACE SCHEMA name [ AUTHORIZATION role ]
```

| Part | Meaning |
| --- | --- |
| `name` | The name of the schema. It can't start with `pg_`. Write `database.name` to create the schema in another database of the server, or `parent.name` for a [nested schema](#nested-schemas). |
| `IF NOT EXISTS` | Leaves a schema of that name as it is and reports success. |
| `OR REPLACE` | [Replaces an empty schema](#replace-a-schema) of that name. It can't be combined with `IF NOT EXISTS`. |
| `AUTHORIZATION role` | Makes `role` the owner of the schema. Without `name`, the schema is named after the role. `CURRENT_USER` and `CURRENT_ROLE` stand for the role the session acts as, and `SESSION_USER` for the role it logged in as. |

## Required privileges

`CREATE SCHEMA` needs the `CREATE` privilege on the database. With `AUTHORIZATION`, the role that runs the statement must also be able to `SET ROLE` to the owner it names.

<a id="examples"></a>

## Query tables of several schemas

`main` is an ordinary schema in SereneDB. An explicit `main.orders` keeps its schema in job bodies, trigger definitions and calls to `query_table('main.orders')`, even when `public.orders` also exists.

Tables in different schemas can have the same name, such as `sales.orders` and `archive.orders`, and one query can read from all of them. This example adds a schema for the product catalog and joins its table with the orders:

<SqlLogicTest id="reference/sql/statements/create-schema/join_schemas" />

## Create a schema if it doesn't exist

Creating a schema that exists is an error. With `IF NOT EXISTS` the statement succeeds and changes nothing, so a setup script can run more than once:

<SqlLogicTest id="reference/sql/statements/create-schema/already_exists" />

## Replace a schema

`CREATE OR REPLACE SCHEMA` drops an empty schema and creates it again, which also resets its owner and its grants. It fails while the schema holds an object:

<SqlLogicTest id="reference/sql/statements/create-schema/or_replace" />

To replace a schema together with its objects, run `DROP SCHEMA staging CASCADE` first.

## Use tables without the schema name

The `search_path` setting lists the schemas SereneDB searches for a name without a schema. A new table goes into the first of them that exists:

<SqlLogicTest id="reference/sql/statements/create-schema/search_path" />

The default is `"$user", public`: first the schema named like the current role, if there is one, then `public`. `SET` changes the path for the session. `ALTER ROLE ... SET search_path` and `ALTER DATABASE ... SET search_path` change it for later sessions. [`USE`](./use.md) switches to a single schema.

## Give other roles access to a schema

A role needs the `USAGE` privilege on a schema to reach its objects, and a privilege on each object it works with:

<SqlLogicTest id="reference/sql/statements/create-schema/grant" />

Grant `CREATE` on the schema to let a role add objects to it. A role without `USAGE` or `CREATE` on a schema gets the error that the schema doesn't exist, where PostgreSQL reports `permission denied for schema`:

<SqlLogicTest id="reference/sql/statements/create-schema/no_usage" />

[Privileges](../../../operate/security/privileges.md) describes grants, default privileges and what each role can see.

## Set the owner of a schema

The role that creates a schema owns it. `AUTHORIZATION` names another owner. The second statement creates a schema with the name of the role:

<SqlLogicTest id="reference/sql/statements/create-schema/authorization" />

## List the schemas of a database

In `psql`, `\dn` lists the schemas and their owners. In SQL, query `information_schema.schemata`:

<SqlLogicTest id="reference/sql/statements/create-schema/list" />

## Rename or drop a schema

`ALTER SCHEMA` renames a schema or gives it another owner:

<SqlLogicTest id="reference/sql/statements/create-schema/alter" />

`DROP SCHEMA` removes an empty schema. With `CASCADE`, it drops the objects in the schema too. See [`DROP`](./drop.md).

<SqlLogicTest id="reference/sql/statements/create-schema/drop" />

## Nested schemas

A schema can hold other schemas. Put the name of the parent in front, and name the objects inside with the full path:

<SqlLogicTest id="reference/sql/statements/create-schema/nested" />

`search_path` and `USE` take only schemas of the top level:

<SqlLogicTest id="reference/sql/statements/create-schema/nested_search_path" />

System views such as `pg_tables` and `information_schema.tables` show the last part of the path as the schema, `europe` in this example.

## Differences from PostgreSQL

- `OR REPLACE` and nested schemas are additions to PostgreSQL.
- `CREATE SCHEMA` takes no further `CREATE` or `GRANT` statements after the name. `CREATE SCHEMA hr CREATE TABLE staff (id INTEGER)` is a syntax error, so write the two statements separately.
- `COMMENT ON SCHEMA` fails with `Adding comments to schemas is not implemented`.

## See also

- [`CREATE TABLE`](./create-table.md)
- [`USE`](./use.md)
- [`GRANT`](./grant.md)
