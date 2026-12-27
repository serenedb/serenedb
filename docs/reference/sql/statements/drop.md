---
redirect_from:
    - /docs/sql/statements/drop
title: "DROP: remove tables, views and objects"
sidebar_label: DROP
description: "Remove tables, views and other catalog objects with DROP. Use CASCADE to drop dependent objects, and IF EXISTS to skip missing ones."
split: headings
sidebar_position: 27
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './drop.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `DROP` statement removes a catalog entry added previously with the `CREATE` command.

## Examples

Delete the table with the name `tbl`:

<SqlLogicTest id="reference/sql/statements/drop/example_001" />

Drop the view with the name `view1`; do not throw an error if the view does not exist:

<SqlLogicTest id="reference/sql/statements/drop/example_002" />

Drop function `fn`:

<SqlLogicTest id="reference/sql/statements/drop/example_003" />

Drop index `idx`:

<SqlLogicTest id="reference/sql/statements/drop/example_004" />

Drop schema `sch`:

<SqlLogicTest id="reference/sql/statements/drop/example_005" />

Drop sequence `seq`:

<SqlLogicTest id="reference/sql/statements/drop/example_006" />

Drop macro `mcr`:

<SqlLogicTest id="reference/sql/statements/drop/example_007" />

Drop macro table `mt`:

<SqlLogicTest id="reference/sql/statements/drop/example_008" />

Drop type `typ`:

<SqlLogicTest id="reference/sql/statements/drop/example_009" />

Drop text search dictionary `dict`:

<SqlLogicTest id="reference/sql/statements/drop/example_014" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

## Dependencies of Dropped Objects

SereneDB tracks which objects depend on others. By default or if the `RESTRICT` clause is provided, the entry will not be dropped if there are any other objects that depend on it. If the `CASCADE` clause is provided then all the objects that are dependent on the object will be dropped as well.

<SqlLogicTest id="reference/sql/statements/drop/example_010" />

The `CASCADE` modifier drops both myschema and `myschema.t1`:

<SqlLogicTest id="reference/sql/statements/drop/example_011" />

A `DROP` statement may name several objects of one kind, separated by commas. They are dropped together: an object that depends on another object of the list does not stop the drop, whatever order they are listed in. If one of the names does not exist (without `IF EXISTS`), or an object outside the list depends on one of them, the statement fails and drops nothing:

<SqlLogicTest id="reference/sql/statements/drop/example_016" />

An argument list after the name of a function or macro, scalar or table, drops one of its [overloads](./create-macro.md#overloading).

The following dependencies are tracked and thus will raise an error if the user tries to drop the object in the first column without the `CASCADE` modifier:

| Dropped object | What depends on it | What `CASCADE` drops with it |
| --- | --- | --- |
| `SCHEMA` | Every object in the schema | The objects |
| `SERVER` | A view, function or trigger that reads through it | The view, function or trigger |
| Any other object | A view or function that uses it | The view or function |
| `TYPE`, `SEQUENCE`, `FUNCTION`, `MACRO` | A macro that uses it as the type or in the default of a parameter | The macro |
| `TABLE` | A foreign key that references it | The foreign key |
| `TABLE` | A trigger on another table that uses it | The trigger |
| `SEQUENCE` | A column default that uses it | The default |
| `TYPE` | A table column of the type | The column |
| `TYPE` | Another type that contains it or is made over it | The other type |
| `FUNCTION`, `MACRO`, `TEXT SEARCH DICTIONARY` | A column default or `CHECK` constraint that uses it | The default or the constraint |
| `FUNCTION`, `MACRO`, `TEXT SEARCH DICTIONARY` | A generated column that uses it | The column |
| `FUNCTION`, `MACRO`, `TEXT SEARCH DICTIONARY` | An index that uses it | The index |
| `TABLE`, `VIEW` | An element of a [property graph](./create-property-graph.md#dependencies) over it | The element and the edges that end at it. The graph stays |
| `TYPE`, `SEQUENCE`, `FUNCTION`, `MACRO`, `TEXT SEARCH DICTIONARY` | A property of a property graph that uses it | The property. The graph stays |

Temporary objects of the session count too: a table can't be dropped while a temporary view reads it. Those of other sessions don't, they fail once the object is gone.

These uses are not tracked. The object is dropped, and what uses it fails afterwards:

- A [macro](./create-macro.md#text-of-a-macro) that names the object in its text.
- A function or procedure whose body is a string that names the object.
- A [job](./create-job.md) that names the object in its body.
- A view, function or trigger that reads a table of a [foreign server](./create-server.md), when the table goes on that server.

A [secret](./create-secret.md) that a server uses can't be dropped, with `CASCADE` neither: give the server another one with `ALTER SERVER`, or replace the secret.

### Dependencies on Views

Views that reference a table are tracked as dependents of that table. If a view references a table and the table is dropped with `RESTRICT` (the default), then the drop is rejected and the view stays valid:

<SqlLogicTest id="sql/statements/drop/view_dependency/example_012" />

### Dependencies across Databases

A view or function may read objects of another database, and a table may take a column default (`nextval`) or a column type from one. Those references are tracked the same way: dropping the referenced object with `RESTRICT` is rejected, and so is `DROP DATABASE` while an object of another database depends on one of its objects. `CASCADE` also drops a dependent view or function in the other database; a dependent table stays, and a column default that used a dropped sequence is removed:

<SqlLogicTest id="sql/statements/drop/cross_database_dependency/example_013" />

`DROP DATABASE ... CASCADE` drops the dependents in other databases together with the database:

<SqlLogicTest id="sql/statements/drop/cross_database_dependency/example_015" />

The same holds between concurrent transactions: when one transaction drops an object and another adds a reference to it from another database, whichever commits second fails at `COMMIT` and changes nothing.

## Reclaiming Disk Space

`DROP TABLE`, `DROP INDEX` and `DROP DATABASE` remove the files of the dropped objects once the dropping transaction commits and no running query reads them; while a [backup](../../../operate/backup.md) runs, the files it uses stay until `pg_backup_stop`. `PRAGMA database_size` reports, for each database, the size of its tables and indexes in `database_size`:

<SqlLogicTest id="reference/sql/statements/drop/example_013" />
