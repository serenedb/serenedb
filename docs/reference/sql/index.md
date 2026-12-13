---
redirect_from:
    - /docs/sql/introduction
title: "SQL tutorial: create, query, join and search tables in SereneDB"
sidebar_label: SQL Introduction
description: "Learn SQL with SereneDB step by step: create two tables, load rows, filter, sort, join and group them, change the data and search text with an index."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB is an open-source database for real-time search analytics, under the Apache License 2.0. It keeps data in tables and answers questions about it in SQL. Its SQL is PostgreSQL's, with additions for search and analytics. For a longer introduction to SQL itself, see the [PostgreSQL tutorial](https://www.postgresql.org/docs/current/tutorial-sql-intro.html). This tutorial starts from an empty database and covers the statements you will use most. The examples are about a small bookshop and build on each other, so run them in order.

If you know SQL from PostgreSQL, read [what SereneDB adds](#what-serenedb-adds) at the end and the [compatibility page](../postgresql-compatibility/sql.md), which lists the differences.

<a id="concepts"></a>

## Before you start

[Install SereneDB](../../get-started/install/index.md), start the server and connect with `psql`:

```sh
psql -h localhost -p 7890 -U postgres
```

A statement ends with a semicolon and can span several lines. Extra spaces and line breaks don't matter. Text from `--` to the end of a line is a comment. Letter case doesn't matter in keywords and in names without quotes: `SELECT`, `select`, `Books` and `books` all work, and SereneDB stores the name in [lower case](./identifiers-and-keywords.md#rules-for-case-sensitivity).

<a id="creating-a-new-table"></a>

## Create tables

`CREATE TABLE` takes the name of the table and a list of columns, each with a type. The first table holds authors:

<SqlLogicTest id="reference/sql/index/create_authors" />

The second one holds their books:

<SqlLogicTest id="reference/sql/index/create_books" />

`PRIMARY KEY` makes sure that no two rows have the same `id`. These are the types you need most often:

| Type | Values |
| --- | --- |
| `INTEGER`, `SMALLINT`, `BIGINT` | Whole numbers of different sizes |
| `DECIMAL(6, 2)` | Exact numbers, here with 6 digits of which 2 follow the decimal point |
| `FLOAT`, `DOUBLE` | Approximate numbers with a fraction, in single or double precision |
| `VARCHAR`, `TEXT` | Text of any length. `VARCHAR(n)` and `CHAR(n)` work too, but the length has no effect. |
| `DATE` | A day, without a time |
| `TIME`, `TIMESTAMP` | A time of day, and a day with a time |

[Data types](./types/index.md) lists all of them.

<a id="populating-a-table-with-rows"></a>

## Add rows

`INSERT` adds rows. The values follow the order of the columns in the table:

<SqlLogicTest id="reference/sql/index/insert_authors" />

Text and dates go in single quotes, and dates have the form `'YYYY-MM-DD'`. Numbers need no quotes.

It is safer to name the columns, because the statement then keeps working when the table gets another column:

<SqlLogicTest id="reference/sql/index/insert_columns" />

Named columns can come in any order, and you can leave some out. This book has no known author and no price yet, so both columns are empty, which SQL calls `NULL`:

<SqlLogicTest id="reference/sql/index/insert_some_columns" />

### Load a file

`COPY` loads a whole file and is much faster than `INSERT` for many rows. Save these two lines as `new_books.csv`:

```csv
id,title,author_id,price,published
5,The Night Ferry,2,14.00,2024-01-20
```

Then load it:

<SqlLogicTest id="reference/sql/index/copy" hideResult />

The file has to be on the machine that runs the server. To load a file from your own machine, use `\copy` in `psql`. [Data import](../../data/index.md) describes the other ways to load data.

<a id="querying-a-table"></a>

## Query a table

`SELECT` reads rows. Put the columns you want after `SELECT` and the table after `FROM`. `*` stands for all columns:

<SqlLogicTest id="reference/sql/index/select_all" />

Instead of a column, you can write an expression. `AS` gives the result a name:

<SqlLogicTest id="reference/sql/index/select_expressions" />

### Filter rows

`WHERE` keeps the rows for which a condition is true. Combine conditions with `AND`, `OR` and `NOT`:

<SqlLogicTest id="reference/sql/index/where" />

### Sort rows

Without `ORDER BY`, the rows can come back in any order. Sort by one column or by several. `DESC` sorts from the highest to the lowest value:

<SqlLogicTest id="reference/sql/index/order_by" />

Rows with equal values in all the sort columns can still change places. Add a unique column, such as `id`, when the order must always be the same.

`LIMIT` returns only the first rows:

<SqlLogicTest id="reference/sql/index/limit" />

### Remove duplicates

`DISTINCT` returns each result row once:

<SqlLogicTest id="reference/sql/index/distinct" />

<a id="joins-between-tables"></a>

## Join tables

A join combines rows of two tables. This query finds the author of each book by comparing `author_id` with the `id` of the author:

<SqlLogicTest id="reference/sql/index/join" />

`id` exists in both tables, so the query has to say which one it means, as in `books.id`. Otherwise SereneDB reports an error:

<SqlLogicTest id="reference/sql/index/join_ambiguous" />

Writing the table in front of every column is good practice in joins. The query then keeps working when one of the tables gets a column with a name the other already has.

You may also see joins with a comma between the tables and the condition in `WHERE`. The result is the same:

<SqlLogicTest id="reference/sql/index/join_comma" />

### Keep rows without a match

The joins above leave out "Letters from the Harbor", because it has no author. These are inner joins, which return only the pairs that match. `LEFT JOIN` is an outer join: it keeps every row of the table on the left and fills the columns of the other table with `NULL` where nothing matches.

<SqlLogicTest id="reference/sql/index/left_join" />

### Join a table with itself

A query can read the same table twice under two names. This one finds books by the same author:

<SqlLogicTest id="reference/sql/index/self_join" />

[`FROM` and `JOIN`](./select/joins.md) describes the other kinds of joins.

<a id="aggregate-functions"></a>

## Summarize rows

Aggregate functions compute one value from many rows, such as `count`, `sum`, `avg`, `min` and `max`. `count(*)` counts rows and `count(price)` the rows with a price:

<SqlLogicTest id="reference/sql/index/aggregates" />

To find the most expensive book, you might compare its price with `max(price)`. This is an error, because `WHERE` picks the rows before the aggregate function sees them:

<SqlLogicTest id="reference/sql/index/aggregate_in_where" />

Compute the highest price in a subquery instead. It runs on its own, and the outer query uses its result:

<SqlLogicTest id="reference/sql/index/subquery" />

### Group rows

`GROUP BY` computes the aggregate functions for each group of rows with the same value:

<SqlLogicTest id="reference/sql/index/group_by" />

`HAVING` filters the groups:

<SqlLogicTest id="reference/sql/index/having" />

`WHERE` and `HAVING` can work together. `WHERE` chooses the rows that go into the groups, then `HAVING` chooses among the finished groups. This query counts the books whose title starts with "The " and keeps the authors whose highest price among them is below 13:

<SqlLogicTest id="reference/sql/index/where_and_having" />

Put a condition that needs no aggregate function in `WHERE`, so the rows it removes are never grouped. A `HAVING` condition on a grouping column runs the same way: SereneDB applies it to the rows before it groups them, and `EXPLAIN` shows the same plan for both forms. [Pattern matching](./functions/pattern-matching.md) explains `LIKE` and its relatives.

<a id="updates"></a>

## Change rows

`UPDATE` changes the rows that match its `WHERE` clause:

<SqlLogicTest id="reference/sql/index/update" />

<a id="deletions"></a>

`DELETE` removes rows:

<SqlLogicTest id="reference/sql/index/delete" />

<DocCallout type="attention">
Without `WHERE`, `DELETE FROM books` removes every row of the table and `UPDATE` changes every row. SereneDB doesn't ask for confirmation.
</DocCallout>

To try a change first, run it between `BEGIN` and `ROLLBACK`. See [Transactions](./statements/transactions.md).

## What SereneDB adds

SereneDB is a search and analytics database, so its SQL goes beyond PostgreSQL's in a few areas.

**Text search.** `LIKE` compares characters. An inverted index splits the text into words and finds the rows that contain them, in any letter case:

<SqlLogicTest id="reference/sql/index/search" />

The same index can rank results by relevance and find similar vectors. The [quick start](../../get-started/quick-start.md) shows all of it on a larger dataset, and [Inverted Index](../../search/index.md) explains how it works.

**Files as tables.** `FROM` accepts the name of a Parquet, CSV or JSON file, also in object storage: `SELECT * FROM 'new_books.csv'`. See [data sources](../../data/index.md).

**Shorter queries.** `GROUP BY ALL`, `SELECT * EXCLUDE (price)` and a query that starts with `FROM` save typing. [SQL extensions](../postgresql-compatibility/serenedb-extensions.md) lists these forms.

## Clean up

`DROP TABLE` removes a table with its rows and indexes:

<SqlLogicTest id="reference/sql/index/drop" />
