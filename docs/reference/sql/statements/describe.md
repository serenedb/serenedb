---
redirect_from:
    - /docs/cookbook/meta/describe
    - /docs/sql/statements/describe
    - /docs/guides/meta/describe
    - /docs/preview/guides/meta/describe
    - /docs/stable/guides/meta/describe
title: "DESCRIBE: list columns and their types"
sidebar_label: DESCRIBE
description: "List the column names and types of a table, view, query or file with DESCRIBE, and keep the list in a table of its own."
sidebar_position: 25
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`DESCRIBE` returns the columns of a table, a view or a query, one row per column, with its name, its type, whether it accepts `NULL`, and whether it is part of a key.

<a id="usage"></a>

## Describing a Table

Write `DESCRIBE TABLE` and the name of a table or view:

<SqlLogicTest id="reference/sql/statements/describe/example_001" />

## Describing a Query

Put `DESCRIBE` in front of a query to get the columns of its result:

<SqlLogicTest id="reference/sql/statements/describe/example_002" />

A result column that is a column of a table keeps the table's key, default and `NOT NULL`, also through subqueries, `WITH` queries and joins. On the side of an outer join whose rows can be missing, it accepts `NULL`. A computed column accepts `NULL` and has no key or default.

## Using `DESCRIBE` in a Subquery

A `DESCRIBE` in parentheses works as a subquery, so its rows can be filtered, joined or stored. Save the description of a table in another table:

<SqlLogicTest id="reference/sql/statements/describe/example_003" />

## Describing Remote Tables

`DESCRIBE TABLE` also takes the path of a data file in quotes, local, over HTTP(S) or on S3, and returns the columns SereneDB reads from it:

<SqlLogicTest id="reference/sql/statements/describe/example_004" />

A name after [`SHOW`](show.md) is read as a setting, so `SHOW` does not describe a table.

<a id="alias"></a>

## See Also

- [`SHOW`](show.md) lists tables, schemas and databases.
- [`SUMMARIZE`](summarize.md) adds statistics of the values to each column.
