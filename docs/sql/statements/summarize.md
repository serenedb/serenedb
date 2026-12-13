---
title: SUMMARIZE
description: "Get summary statistics for each column of a table, view or query with SUMMARIZE, such as min, max and null percentage."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `SUMMARIZE` statement returns summary statistics for a table, view or a query.

## Syntax

- `SUMMARIZE TABLE name` or `SUMMARIZE name` summarizes a table or view.
- `SUMMARIZE TABLE 'path'` summarizes a file, local or over HTTP(S) or S3.
- `SUMMARIZE query` summarizes the result of a query.

## Output

`SUMMARIZE` returns one row per column of its input, with these columns:

| Column | Contents |
| :-- | :-- |
| `column_name` | Name of the column |
| `column_type` | Type of the column |
| `min`, `max` | Smallest and largest value |
| `approx_unique` | Approximate number of distinct values |
| `avg`, `std` | Mean and standard deviation; `NULL` for `VARCHAR` columns |
| `q25`, `q50`, `q75` | Approximate 25th, 50th and 75th percentiles; `NULL` for `VARCHAR` columns |
| `count` | Number of rows |
| `null_percentage` | Percentage of `NULL` values in the column, rounded to two decimals; under 0.005% shows as `0.00` |

## Usage

<SqlLogicTest id="sql/statements/summarize/example_001" />

To summarize a query, prepend `SUMMARIZE` to a query.

<SqlLogicTest id="sql/statements/summarize/example_002" />

`SUMMARIZE` can be used as a subquery, for example to filter its result or to save it with `CREATE TABLE ... AS`.

## See Also

To explore a new dataset with `SUMMARIZE` (finding `NULL`-heavy columns, candidate keys and out-of-range values, and checking a file before loading it), see [Exploring a New Dataset with `SUMMARIZE`](../../cookbook/meta/summarize.md).
