---
redirect_from:
    - /docs/sql/statements/alter_view
title: ALTER VIEW
description: "Rename a view or its columns with ALTER VIEW, change its security_invoker option, or move it to another schema with SET SCHEMA, which needs the CREATE privilege on that schema."
split: headings
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `ALTER VIEW` statement changes an existing view: its name, its schema, its owner, the names of its columns or its options. The query stays as it is, [`CREATE OR REPLACE VIEW`](./create-view.md) changes that.

## Examples

Rename a view:

<SqlLogicTest id="reference/sql/statements/alter-view/example_001" />

Move a view to another schema:

<SqlLogicTest id="reference/sql/statements/alter-view/example_002" />

`SET SCHEMA` needs the `CREATE` privilege on the target schema, which must not already hold a relation of that name.

Rename a column of a view:

<SqlLogicTest id="reference/sql/statements/alter-view/example_003" />

Read the tables of a view with the rights of whoever queries it, and go back to the rights of its owner:

<SqlLogicTest id="reference/sql/statements/alter-view/example_004" />

## Syntax

```sql
ALTER VIEW [ IF EXISTS ] name RENAME TO new_name
ALTER VIEW [ IF EXISTS ] name RENAME [ COLUMN ] column_name TO new_column_name
ALTER VIEW [ IF EXISTS ] name SET SCHEMA new_schema
ALTER VIEW [ IF EXISTS ] name OWNER TO new_owner
ALTER VIEW [ IF EXISTS ] name SET ( security_invoker [ = boolean ] )
ALTER VIEW [ IF EXISTS ] name RESET ( security_invoker )
```

`ALTER TABLE` takes the same actions for a view.

## What uses the view

Views, triggers, indexes and functions with a `RETURN` or `BEGIN ATOMIC` body that use the view follow it: after a rename or a move they work as before, and `pg_get_viewdef` of another view prints the name that the view has at that moment. The view's own query keeps reading the same tables, wherever the view moves.

A [macro](./create-macro.md#text-of-a-macro), and a function whose body is a string, look their names up in each call, so they find a renamed or moved view only under the name they were written with.
