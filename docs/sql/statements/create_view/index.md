---
title: CREATE VIEW
description: "Save a query as a view with CREATE VIEW or CREATE OR REPLACE VIEW, rename its columns, and share only some rows with CREATE SECURE VIEW."
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CREATE VIEW` statement defines a new view in the catalog.

## Examples

Create a simple view:

<SqlLogicTest id="sql/statements/create_view/index/example_001" />

Create a view or replace it if a view with that name already exists:

<SqlLogicTest id="sql/statements/create_view/index/example_002" />

Create a view and replace the column names:

<SqlLogicTest id="sql/statements/create_view/index/example_003" />

The SQL query behind an existing view can be read from the PostgreSQL-compatible [`pg_views`](https://www.postgresql.org/docs/current/view-pg-views.html) catalog:

<SqlLogicTest id="sql/statements/create_view/index/example_004" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

`CREATE VIEW` defines a view of a query. The view is not physically materialized. Instead, the query is run every time the view is referenced in a query.

`CREATE OR REPLACE VIEW` is similar, but if a view of the same name already exists, it is replaced.

If a schema name is given then the view is created in the specified schema. Otherwise, it is created in the current schema. Temporary views exist in a special schema, so a schema name cannot be given when creating a temporary view. The name of the view must be distinct from the name of any other view, table, sequence or index in the same schema.

A view's query keeps the tables, views and functions its names referred to when the view was created: the `search_path` and temporary objects of a session that queries the view do not change what it reads or calls. Only a temporary view resolves names among the temporary objects of its session.

## Secure views

A view can give a role some of a table's rows: grant `SELECT` on the view and not on the table. `CREATE SECURE VIEW` makes sure that a query on such a view reveals nothing about the rows the view leaves out:

- A condition in the query runs only on the rows the view returns, so an error it raises can't show a hidden value. The exceptions are conditions that can't fail, which can run earlier: those built only from columns, constants, comparisons, `AND`, `OR`, `NOT`, `IS NULL`, `IN`, `BETWEEN`, `CASE`, `COALESCE`, casts that always succeed, `starts_with` and the hash functions `md5`, `sha1` and `sha256`, in any combination, such as `md5(name) = md5('x')`. A column the view computes counts as its expression: a condition on a view column `lower(name) AS lname` runs only on the rows the view returns, since `lower` is not in this list.
- A search condition on the view, such as `body @@ ts_phrase('alpha')`, needs an [inverted index](../create_index/inverted.md) that can answer it, and the query returns only the matching rows of the view. `sdb_levenshtein_max_terms` doesn't limit a fuzzy condition in the query, so a hidden row can't change which rows it matches. A fuzzy condition in the view's own query is limited by the `sdb_levenshtein_max_terms` of the session that reads the view, so there a hidden row can change which rows of the view match.
- If the view returns a relevance score such as `bm25()`, only the view's own conditions count towards it. A condition in the query picks rows and leaves their scores unchanged, because a score is computed from the whole index, hidden rows included.
- `stats()` on a column of the view shows no values from the hidden rows.
- `EXPLAIN` shows the view as one step, with the conditions the query applies to it. The view's own query stays hidden.

Here the cast would fail on the hidden row, and the query returns the matching row of the view:

<SqlLogicTest id="sql/statements/create_view/index/example_005" />

A query on a secure view can be slower than the same query on a plain view, because its other conditions wait until the view has filtered its rows.
