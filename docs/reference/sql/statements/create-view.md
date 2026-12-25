---
redirect_from:
    - /docs/sql/statements/create_view
    - /docs/reference/statements/create-view
title: "CREATE VIEW: save a query as a view"
sidebar_label: CREATE VIEW
description: "CREATE VIEW saves a query under a name that other queries read like a table. Examples cover CREATE OR REPLACE VIEW, column names, grants and secure views."
split: headings
sidebar_position: 23
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A view is a saved query that other queries read like a table. `CREATE VIEW` gives the query a name. The examples on this page use a table of orders:

<SqlLogicTest id="reference/sql/statements/create-view/orders" />

This view shows the open ones:

<SqlLogicTest id="reference/sql/statements/create-view/create" />

A view stores no rows. Its query runs each time another query reads the view, so the view always shows the current data of its tables.

## Syntax

```sql
CREATE [ OR REPLACE ] [ TEMPORARY | TEMP ] [ SECURE ] [ RECURSIVE ]
    VIEW [ IF NOT EXISTS ] name [ ( column_name [, ...] ) ]
    [ WITH ( security_invoker = { true | false } ) ]
    AS query
```

| Part | Meaning |
| --- | --- |
| `OR REPLACE` | [Changes the query](#replace-a-view) of a view that exists. It can't be combined with `IF NOT EXISTS`. |
| `TEMPORARY`, `TEMP` | Creates a [temporary view](#temporary-views) for this session. |
| `SECURE` | Creates a [secure view](#secure-views), which hides the rows it leaves out from the queries that read it. |
| `RECURSIVE` | Lets the query [read the view itself](#recursive-views). |
| `IF NOT EXISTS` | Leaves a view of that name as it is and reports success. |
| `name` | The name of the view. `schema.name` creates it in that schema. A name without a schema creates it in the current schema. No other table, view, sequence or index of the schema can have the same name. |
| `column_name` | The [names of the view's columns](#name-the-columns), from left to right. |
| `security_invoker` | With `true`, the view reads its tables with the [privileges of the role that queries it](#give-access-through-a-view). The default is `false`. |
| `query` | A `SELECT` or `VALUES` statement, which can start with `WITH`. |

## Required privileges

`CREATE VIEW` needs the `CREATE` privilege on the schema, and a temporary view needs `TEMPORARY` on the database. The owner of the view needs `SELECT` on the tables the view reads. `CREATE OR REPLACE VIEW` works only for the view's owner.

<a id="examples"></a>

## Name the columns

The columns of a view have the names of the query's columns. To choose other names, list them after the name of the view:

<SqlLogicTest id="reference/sql/statements/create-view/columns" />

With fewer names than columns, the remaining columns keep the names from the query.

## Replace a view

`CREATE OR REPLACE VIEW` gives an existing view another query, or creates the view if it doesn't exist. The view keeps its owner and its grants:

<SqlLogicTest id="reference/sql/statements/create-view/replace" />

The new query must return the existing columns first, with the same names, in the same letter case, and the same types. It can add columns at the end. Anything else is an error:

<SqlLogicTest id="reference/sql/statements/create-view/replace_error" />

To change the existing columns, drop the view and create it again.

## Give access through a view

A view can give a role some rows or columns of a table. Grant `SELECT` on the view and nothing on the table:

<SqlLogicTest id="reference/sql/statements/create-view/grant" />

The role can query `open_orders`, because a view reads its tables with the privileges of its owner. To use the privileges of the role that runs the query, set `security_invoker`:

<SqlLogicTest id="reference/sql/statements/create-view/security_invoker" />

A role that queries `shipped_orders` needs `SELECT` on `orders` as well. The functions a view calls always run with the privileges of the role that runs the query.

A view reads its tables with its owner's [privileges](../../../operate/security/privileges.md). `WITH (security_invoker = true)` makes it read them with the privileges of the role that queries it. The option takes `true`, `false`, `on`, `off`, `yes`, `no`, `1` or `0`, and `WITH (security_invoker)` alone means `true`; any other value is an error.

## Secure views

A plain view can tell a role something about the rows it leaves out. `stats()` on a column, for example, returns the smallest and the largest value of the whole table. `CREATE SECURE VIEW` prevents this:

- A condition in the query runs only on the rows the view returns, so an error it raises can't show a hidden value. The exceptions are conditions that can't fail, which can run earlier: those built only from columns, constants, comparisons, `AND`, `OR`, `NOT`, `IS NULL`, `IN`, `BETWEEN`, `CASE`, `COALESCE`, casts that always succeed, `starts_with` and the hash functions `md5`, `sha1` and `sha256`, in any combination, such as `md5(name) = md5('x')`. A column the view computes counts as its expression: a condition on a view column `lower(name) AS lname` runs only on the rows the view returns, since `lower` is not in this list.
- A search condition on the view, such as `body @@ ts_phrase('alpha')`, needs an [inverted index](./create-index.md) that can answer it, and the query returns only the matching rows of the view. `sdb_levenshtein_max_terms` doesn't limit a fuzzy condition in the query, so a hidden row can't change which rows it matches. A fuzzy condition in the view's own query is limited by the `sdb_levenshtein_max_terms` of the session that reads the view, so there a hidden row can change which rows of the view match.
- If the view returns a relevance score such as `bm25()`, only the view's own conditions count towards it. A condition in the query picks rows and leaves their scores unchanged, because a score is computed from the whole index, hidden rows included.
- `stats()` on a column of the view shows no values from the hidden rows.
- `EXPLAIN` shows the view as one step, with the conditions the query applies to it. The view's own query stays hidden.

In this example, `payments` has a row outside the view whose `amount` isn't a number. The cast would fail on that row, and the query returns the matching row of the view:

<SqlLogicTest id="reference/sql/statements/create-view/secure" />

A query on a secure view can be slower than the same query on a plain view, because its other conditions wait until the view has filtered its rows.

## Temporary views

A temporary view belongs to the session that creates it and disappears when the session ends. Only a temporary view can read temporary tables.

<SqlLogicTest id="reference/sql/statements/create-view/temporary" />

The name of a temporary view takes no schema. While it exists, it hides a table or view of the same name from the session's queries. Put the schema in front to reach the other one, as in `public.large_orders`.

## Recursive views

The query of a recursive view can read the view itself. It starts with the first rows and adds the rows it finds from them, which suits trees such as an organization chart. A recursive view needs the list of its columns:

<SqlLogicTest id="reference/sql/statements/create-view/recursive" />

It is a short form of a view over [`WITH RECURSIVE`](../select/with.md#recursive-ctes).

## Show the query of a view

The [`pg_views`](https://www.postgresql.org/docs/current/view-pg-views.html) system view lists the views with their queries:

<SqlLogicTest id="reference/sql/statements/create-view/definition" />

In `psql`, `\d+ customer_totals` shows the columns and the query. The `sql` column of `sdb_views()` has the `CREATE VIEW` statement, including `SECURE`.

## Change the tables behind a view

A view keeps reading the tables, views and functions its names referred to when it was created. The `search_path` and the temporary tables of the session that queries it change nothing.

Renaming a table or a column doesn't break the view, and the view's own columns keep their names:

<SqlLogicTest id="reference/sql/statements/create-view/rename_column" />

A column or table that a view uses can't be dropped:

<SqlLogicTest id="reference/sql/statements/create-view/drop_column" />

With `CASCADE`, the views that use it are dropped too.

A view with `SELECT *` also returns the columns the table gets later:

<SqlLogicTest id="reference/sql/statements/create-view/star" />

List the columns in the view's query if the applications that read it expect a fixed set.

## Rename or drop a view

[`ALTER VIEW`](./alter-view.md) renames a view or moves it to another schema, and [`DROP VIEW`](./drop.md) removes it:

<SqlLogicTest id="reference/sql/statements/create-view/change_and_drop" />

## Differences from PostgreSQL

- Views are read-only. `INSERT`, `UPDATE` and `DELETE` work on tables, and `WITH CHECK OPTION` is a syntax error.
- There are no materialized views. To store the result of a query, use [`CREATE TABLE ... AS`](./create-table.md#create-table--as-select-ctas) and refresh the table with a [job](./create-job.md). To search the rows of a view, [index the view](../../../search/views.md).
- In PostgreSQL, a view with `SELECT *` keeps the columns the table had when the view was created.
- `CREATE SECURE VIEW` takes the place of the `security_barrier` option.

## See also

- [`CREATE TABLE`](./create-table.md)
- [`GRANT`](./grant.md)
- [Privileges](../../../operate/security/privileges.md)
