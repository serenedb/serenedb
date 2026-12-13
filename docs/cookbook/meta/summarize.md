---
redirect_from:
- /docs/guides/meta/summarize
- /docs/preview/guides/meta/summarize
- /docs/stable/guides/meta/summarize
title: "Exploring a New Dataset with SUMMARIZE: ranges, NULLs and distinct values"
sidebar_label: Summarize
description: "Get a first look at an unfamiliar table or file with SUMMARIZE: spot out-of-range values, NULL-heavy columns and candidate keys, keep the summary, and check a remote file before loading it."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A new table or file raises the same first questions: what ranges do the values span, which columns have gaps, and which columns could serve as keys or categories. One `SUMMARIZE` answers them all at once. This page shows how to read its result and filter it; the syntax and every output column are in the [`SUMMARIZE` reference](../../sql/statements/summarize.md).

## Take a first look

Below is a sample `lineitem` table modeled on the TPC-H schema:

<SqlLogicTest id="cookbook/meta/summarize/example_003" />

`SUMMARIZE` followed by the table name returns one row per column:

<SqlLogicTest id="cookbook/meta/summarize/example_004" />

## Read the result

- **Ranges:** `min` and `max` show values outside the range you expect, such as a negative quantity or a date decades off.
- **Distinct values:** `approx_unique` close to `count` marks a candidate key; a small `approx_unique` marks a column that works as a category, such as `l_returnflag` or `l_shipmode` above.
- **Gaps:** `null_percentage` is the share of `NULL` values in the column, rounded to two decimals.
- **Distribution:** `q25`, `q50` and `q75` show where the values sit between `min` and `max`.

`approx_unique` and the quantiles are approximate values. `avg`, `std` and the quantiles are `NULL` for `VARCHAR` columns.

## Find the columns with NULLs

The result of `SUMMARIZE` is a relation, so it can be filtered like any query. Here it lists the columns whose `null_percentage` is above zero:

<SqlLogicTest id="cookbook/meta/summarize/example_007" />

Because `null_percentage` is rounded to two decimals, a share of `NULL` values under 0.005% shows as `0.00`: in a table of 30,000 rows, a column with one `NULL` is left out by this filter. To get the exact number of `NULL` values in a column, subtract `count(column)` from `count(*)`:

<SqlLogicTest id="cookbook/meta/summarize/example_008" />

## Keep the summary

To compare a dataset's statistics over time, save its summary as a table:

<SqlLogicTest id="cookbook/meta/summarize/example_005" />

## Check a file before loading it

`SUMMARIZE TABLE` also reads a file over HTTP(S) or S3, so you can check its columns before you [import the CSV](../file_formats/csv_import.md) or [the Parquet file](../file_formats/parquet_import.md):

<SqlLogicTest id="cookbook/meta/summarize/example_006" />
