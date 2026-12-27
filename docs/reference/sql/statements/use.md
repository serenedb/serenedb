---
redirect_from:
    - /docs/sql/statements/use
title: "USE: set the default database and schema"
sidebar_label: USE
description: "Set the default database and schema of a session with USE, and see how it changes search_path, current_database() and current_schema()."
split: headings
sidebar_position: 44
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './use.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The `USE` statement sets the default database for the current session, and with a second name also the default schema. Objects referenced without a `database.schema.` qualifier resolve against this default and are created in it. `current_database()` and `current_schema()` report the active selection.

## Examples

Select a database as the default; unqualified names then resolve inside it:

<SqlLogicTest id="reference/sql/statements/use/example_001" />

Select a database and schema together — `USE shop.analytics` sets the database to `shop` and the schema to `analytics`:

<SqlLogicTest id="reference/sql/statements/use/example_003" />

A [foreign server](./create-server.md) and an [attached database](./attach.md) can be the default like any other database.

A single name can also be a string, as in `USE 'shop'`.

## Relationship to `search_path`

`USE` is a convenience wrapper over the [`search_path`](./set.md) session variable: it switches the current database, and with a schema it **replaces `search_path` with the single schema you selected**:

<SqlLogicTest id="reference/sql/statements/use/example_004" />

The "default schema" is just the head of `search_path` — what [`current_schema()`](../functions/catalog.md) returns and where unqualified objects are created. Selecting a database alone gives `search_path` the value that a login to that database starts with: the one stored with `ALTER ROLE ... IN DATABASE`, `ALTER ROLE` or `ALTER DATABASE`, and else the default. To keep several schemas on the path, set [`search_path`](./set.md) directly instead of using `USE`.

An unqualified name is looked up in the session's temporary objects first, then among the built-in functions, types and system catalogs (`pg_catalog`), and only then in the schemas of `search_path`, so a function named like a built-in one, or a table named like a `pg_catalog` table or view, does not replace it for sessions that have its schema on the path. A call chooses among the functions of its name in all of these places: the one whose parameters fit the arguments best is called, and of two that fit equally well the one that comes first in that order. So a function on the path is still reached by a call that it fits better than any overload of the built-in function. A macro whose parameters have no types takes every argument, so the order alone decides about it: it is called when it comes first, and later only when no function before it takes the call. Temporary functions come last: without `pg_temp.` in front, one is called only when no other function of its name takes the call. A `search_path` that lists `pg_catalog` itself, such as `SET search_path = myschema, pg_catalog`, searches the built-ins at that position instead, as `current_schemas(true)` shows.

The effect of each form on the session:

| Statement | `current_database()` | `current_schema()` | `search_path` |
|---|---|---|---|
| *(session default)* | `postgres` | `public` | `"$user", public` |
| `USE shop` | `shop` | *(first schema of the path)* | *(as after a login to `shop`)* |
| `USE shop.analytics` | `shop` | `analytics` | `analytics` |
| `SET search_path = analytics` | *(unchanged)* | `analytics` | `analytics` |

<DocCallout type="tip">

`USE name` always means a database or a server, never a schema of the current database, so a schema with the same name changes nothing. 

To select a schema of the current database, set `search_path` to it, or name both: `USE <database>.<schema>`.

</DocCallout>

A `USE` in a transaction that rolls back is undone, and [`DISCARD ALL`](./discard.md) returns the session to the database it logged in to.

## See also

- [CREATE DATABASE](./create-database.md) — create a database to `USE`
- [SET](./set.md) — set `search_path` (and other variables) directly

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />
