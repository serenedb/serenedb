---
redirect_from:
    - /docs/sql/statements/comment_on
title: COMMENT ON
description: "Attach a comment to a table, a column or another catalog object with COMMENT ON, and read it back."
split: headings
sidebar_position: 8
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './comment-on.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `COMMENT ON` statement allows adding metadata to catalog entries (tables, columns, etc.). It follows the [PostgreSQL syntax](https://www.postgresql.org/docs/16/sql-comment.html).

## Examples

Create a comment on a `TABLE`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_001" />


Create a comment on a `COLUMN`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_002" />


To unset a comment, set it to `NULL`, e.g.:

<SqlLogicTest id="reference/sql/statements/comment-on/example_009" />


Commenting on a `VIEW`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_003" />


Commenting on an `INDEX`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_004" />


Commenting on a `SEQUENCE`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_005" />


Commenting on a [`PROPERTY GRAPH`](./create-property-graph.md):

<SqlLogicTest id="reference/sql/statements/comment-on/example_021" />


Commenting on a `TYPE`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_006" />


Commenting on a `MACRO`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_007" />


Commenting on a `MACRO TABLE`:

<SqlLogicTest id="reference/sql/statements/comment-on/example_008" />

## Functions and procedures

`COMMENT ON FUNCTION`, `COMMENT ON PROCEDURE` and `COMMENT ON ROUTINE` comment on the overload the argument list after the name names, or on the function's only overload when the list is left out; with several overloads and no list, the statement fails with `function name "..." is not unique`. Each overload keeps its own comment, which `obj_description(oid, 'pg_proc')` reads back:

<SqlLogicTest id="reference/sql/statements/comment-on/example_019" />

Commenting on an overload takes its owner.


## Databases and roles

`COMMENT ON DATABASE` and `COMMENT ON ROLE` comment on the objects every database shares. `shobj_description(oid, 'pg_database')` and `shobj_description(oid, 'pg_authid')` read the comments back, and `pg_shdescription` lists them:

<SqlLogicTest id="reference/sql/statements/comment-on/example_018" />

Commenting on a database takes its owner, or a member of the owning role. Commenting on a role takes the `CREATEROLE` attribute and the `ADMIN` option on the role, and a superuser for a superuser role; anyone else gets `permission denied`. A database that does not exist only produces a warning.

`COMMENT ON TABLESPACE` works in the same way, and `shobj_description(oid, 'pg_tablespace')` reads it back.

<a id="limitations"></a>

## Other objects

`COMMENT ON` also takes a `SCHEMA`, `DOMAIN`, `TEXT SEARCH DICTIONARY`, `SERVER`, `SUBSCRIPTION` and [`JOB`](./create-job.md), and the parts of a table: `CONSTRAINT name ON table` and `TRIGGER name ON table`. Each takes the owner of the object, or of the table. [`pg_description`](../../system-catalogs/pg-catalog.md) lists the comments of the database:

<SqlLogicTest id="reference/sql/statements/comment-on/example_020" />

A comment on an object goes with the object when it is dropped, and stays when it is renamed, moved to another schema or altered.

## Reading Comments

Comments can be read by querying the `comment` column of the respective [metadata functions](../../../reference/system-catalogs/sdb-functions.md):

List comments on `TABLE`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_010" />


List comments on `COLUMN`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_011" />


List comments on `VIEW`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_012" />


List comments on `INDEX`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_013" />


List comments on `SEQUENCE`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_014" />


List comments on `TYPE`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_015" />


List comments on `MACRO`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_016" />


List comments on `MACRO TABLE`s:

<SqlLogicTest id="reference/sql/statements/comment-on/example_017" />


## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />
