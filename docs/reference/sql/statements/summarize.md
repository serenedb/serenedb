---
redirect_from:
    - /docs/cookbook/meta/summarize
    - /docs/sql/statements/summarize
    - /docs/guides/meta/summarize
    - /docs/preview/guides/meta/summarize
    - /docs/stable/guides/meta/summarize
title: "SUMMARIZE: statistics for every column"
sidebar_label: SUMMARIZE
description: "Get statistics for every column of a table, view, query or file with SUMMARIZE, such as min, max, distinct values, quartiles and the NULL share."
sidebar_position: 40
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`SUMMARIZE` returns statistics for each column of a table, a view or a query, one row per column. It answers the first questions about a new table or file: what ranges the values span, which columns have gaps, and which columns could serve as keys or categories.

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

Write `SUMMARIZE` and the name of a table or view:

<SqlLogicTest id="reference/sql/statements/summarize/example_001" />

Put `SUMMARIZE` in front of a query to get statistics of its result:

<SqlLogicTest id="reference/sql/statements/summarize/example_002" />

<a id="take-a-first-look"></a>

## Example

Create a small `lineitem` table of order lines, modeled on the TPC-H schema:

<SqlLogicTest id="reference/sql/statements/summarize/example_003" />

Summarize it. Text columns get `NULL` for `avg`, `std` and the quartiles, and `DATE` columns for `std`:

<SqlLogicTest id="reference/sql/statements/summarize/example_004" />

## Read the result

- **Ranges:** `min` and `max` show values outside the range you expect, such as a negative quantity or a date decades off.
- **Distinct values:** `approx_unique` close to `count` marks a candidate key; a small `approx_unique` marks a column that works as a category, such as `l_returnflag` or `l_shipmode` above.
- **Gaps:** `null_percentage` is the share of `NULL` values in the column, rounded to two decimals.
- **Distribution:** `q25`, `q50` and `q75` show where the values sit between `min` and `max`.

<a id="find-the-columns-with-nulls"></a>

## Using `SUMMARIZE` in a Subquery

A `SUMMARIZE` in parentheses works as a subquery, so its rows can be filtered, joined or stored. Here it lists the columns whose `null_percentage` is above zero:

<SqlLogicTest id="reference/sql/statements/summarize/example_007" />

Because `null_percentage` is rounded to two decimals, a share of `NULL` values under 0.005% shows as `0.00`: in a table of 30,000 rows, a column with one `NULL` is left out by this filter. To get the exact number of `NULL` values in a column, subtract `count(column)` from `count(*)`:

<SqlLogicTest id="reference/sql/statements/summarize/example_008" />

<a id="keep-the-summary"></a>

To compare a dataset's statistics over time, save its summary as a table:

<SqlLogicTest id="reference/sql/statements/summarize/example_005" />

<a id="check-a-file-before-loading-it"></a>

## Summarizing Remote Tables

`SUMMARIZE TABLE` also takes the path of a data file in quotes, local, over HTTP(S) or on S3, so you can check its columns before you [load a CSV file](../../../data/formats/csv.md) or [a Parquet file](../../../data/formats/parquet.md#keep-it-in-place-or-load-it):

<SqlLogicTest id="reference/sql/statements/summarize/example_006" />

## See Also

[`DESCRIBE`](describe.md) returns the names and types of the columns without statistics.
