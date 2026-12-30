---
redirect_from:
    - /docs/sql/statements/create_type
title: CREATE TYPE
description: "Define custom ENUM, STRUCT or UNION types with CREATE TYPE. Create type aliases, and rename, move or extend a type with ALTER TYPE."
split: headings
sidebar_position: 22
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-type.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CREATE TYPE` statement defines a new type in the catalog.

## Examples

Create a simple `ENUM` type:

<SqlLogicTest id="reference/sql/statements/create-type/example_001" />

[ENUM functions](../functions/enum.md) list the values of such a type and the position of a value.

Create a simple `STRUCT` type:

<SqlLogicTest id="reference/sql/statements/create-type/example_002" />

Create a simple `UNION` type:

<SqlLogicTest id="reference/sql/statements/create-type/example_003" />

Create a [`TUPLE`](../types/struct-and-row.md) type, whose fields have no names:

<SqlLogicTest id="reference/sql/statements/create-type/example_005" />

Create a type alias:

<SqlLogicTest id="reference/sql/statements/create-type/example_004" />

Create a temporary type, visible only to this session:

<SqlLogicTest id="reference/sql/statements/create-type/example_007" />

Move a type to another schema:

<SqlLogicTest id="reference/sql/statements/create-type/example_006" />

`ALTER TYPE ... SET SCHEMA` needs the `CREATE` privilege on the target schema, which must not already hold a type, table or view of that name. Moving a type into the schema it is already in changes nothing. `ALTER TYPE name RENAME TO new_name` renames a type and `ALTER TYPE name OWNER TO new_owner` gives it to another role. Columns, functions and views that use the type follow it. `ALTER TYPE ... ADD VALUE` and `ALTER TYPE ... RENAME VALUE` [change the values of an `ENUM` type](../types/enum.md#changing-values).

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

The `CREATE TYPE` clause defines a new data type available to this SereneDB instance. These new types can then be inspected in the [`sdb_types` table](../../system-catalogs/sdb-functions.md#sdb_types).

A type alias, such as `CREATE TYPE quantity AS INTEGER` or `CREATE TYPE address AS inet`, takes the same values, casts, functions and operators as the type it names. `pg_typeof` returns the name of the alias. A query that combines an alias with another type, in a `UNION` or a `CASE` for example, returns what it would return for the type behind the alias, and a client receives that type's values. To restrict the values as well, use a domain ([`CREATE DOMAIN`](create-domain.md)).

`CREATE TEMPORARY TYPE` (or `CREATE TEMP TYPE`) creates the type in `pg_temp`, the schema of the session's temporary objects, as `CREATE TEMPORARY TABLE` creates a table there: only the session sees it, no other schema can be given, and it is dropped when the session ends.

Every table and view also has a row type with its own name, as in PostgreSQL, so a type cannot take the name of a table or view in the same schema, and a table or view cannot take the name of a type there; renaming into such a name fails the same way. Indexes and sequences have no row type, so their names never clash with a type's.

## Limitations

-   Extending types to support custom operators (such as the PostgreSQL `&&` operator) is not possible via plain SQL.

-   `CREATE OR REPLACE TYPE` replaces only a type that no other object uses. While a table or another object uses the type, the statement fails with `cannot replace type <name> because other objects depend on it`.
