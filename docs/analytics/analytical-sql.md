---
title: Analytical SQL
description: "Summarize, rank and reshape data with SereneDB's analytical SQL, and estimate counts and percentiles on large tables."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

This page shows the analytical SQL of SereneDB on one table of sales. Each section gives a short example of a feature and links to its reference page.

If you are evaluating SereneDB as an [OLAP database](https://serenedb.com/use-cases/olap-database) for roll-ups, slices and pivots, start there.

## Example data

The examples run on a table of 100,000 sales, built with `generate_series` and `random`. [`setseed`](../reference/sql/functions/numeric.md#setseedx) makes `random` return the same numbers on every run, as long as the statement runs on one thread: on several threads, each run gets other numbers. [`SET threads = 1`](../reference/settings.md#threads) keeps the statement that builds the table on one thread:

<SqlLogicTest id="analytics/analytical-sql/sales" />

## Aggregates with `FILTER`

`FILTER (WHERE ...)` after an aggregate limits the rows that reach that aggregate, so one query computes aggregates over different parts of each group. Count all orders and the orders of 400 or more, and sum the revenue of phones, in each region:

<SqlLogicTest id="analytics/analytical-sql/filter" />

The [`FILTER` clause](../reference/sql/select/index.md#filter-clause) has more examples, such as how to turn rows into columns with it.

## Subtotals with `ROLLUP`, `CUBE` and `GROUPING SETS`

`GROUP BY ROLLUP (region, product)` groups the rows by both columns, then by `region` alone, then into one group, and returns the three levels in one result. A column that a level leaves out is `NULL` in the rows of that level, and `grouping` tells the levels apart: 0 for a row of both columns, 1 for the subtotal of a region and 3 for the grand total:

<SqlLogicTest id="analytics/analytical-sql/rollup" />

`CUBE (region, product)` returns every combination of the columns, so it adds a subtotal for each product across the regions. `GROUPING SETS` lists the groupings to compute. Count the orders of each region and of each product, and all orders:

<SqlLogicTest id="analytics/analytical-sql/grouping_sets" />

[`GROUPING SETS`](../reference/sql/select/grouping-sets.md) describes the three forms and `GROUPING_ID`.

## Window functions

A window function computes a value for each row from other rows of the result, and keeps every row. Give the monthly revenue of the north region in the first half of 2024 a running total, the `sum` of the months so far, and the average of the last three months:

<SqlLogicTest id="analytics/analytical-sql/running_total" />

`ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` is the frame of the average: the rows it sees for each row. In the `WITH` query, [`GROUP BY ALL`](../reference/sql/select/index.md#group-by-all) groups by the columns that are not aggregates.

Window functions run after `GROUP BY`, so they can rank groups. Number the regions of each product by revenue with `rank`:

<SqlLogicTest id="analytics/analytical-sql/rank" />

[SQL window functions](../reference/sql/functions/window.md) groups the functions by task (ranking, the previous and next row, running totals and frames) and describes each one.

## Filter rows with `QUALIFY`

`QUALIFY` keeps the rows for which a condition on a window function holds, as `HAVING` keeps groups by a condition on an aggregate. Keep the two customers with the most revenue in each region, with `customer_id` to break ties so that every run returns the same rows:

<SqlLogicTest id="analytics/analytical-sql/qualify" />

Without `QUALIFY`, the condition needs a subquery around the query. [`WINDOW` and `QUALIFY`](../reference/sql/select/window-and-qualify.md#qualify-clause) shows both forms.

## `PIVOT` and `UNPIVOT`

`PIVOT` turns the values of a column into columns. Each product becomes a column, which holds the revenue of the product in each region:

<SqlLogicTest id="analytics/analytical-sql/pivot" />

`PIVOT` takes the names of the new columns from the data. `UNPIVOT` turns columns back into rows: one row per region and product, with the name of each column in `product` and its value in `revenue`:

<SqlLogicTest id="analytics/analytical-sql/unpivot" />

[`PIVOT`](../reference/sql/statements/pivot.md) and [`UNPIVOT`](../reference/sql/statements/unpivot.md) describe their options, such as several aggregates in one `PIVOT`.

## Approximate counts and percentiles

On large inputs, `approx_count_distinct` counts distinct values faster than `count(DISTINCT ...)`, and its result can be off by several percent. On this table, the two differ by half a percent:

<SqlLogicTest id="analytics/analytical-sql/approx_count" />

`quantile_cont` and `quantile_disc` compute a percentile exactly, and `approx_quantile` estimates it, faster on large inputs. The position of a percentile is a fraction from 0 to 1, so 0.5 is the median, and a list of positions returns a list of percentiles:

<SqlLogicTest id="analytics/analytical-sql/quantiles" />

When a query runs on several threads, as it does on large inputs, `approx_quantile` can return a slightly different estimate on each run. The positions 0 and 1 return the smallest and largest finite value instead of an estimate, exact up to the 15 digits a `DOUBLE` holds.

The two exact functions differ when a percentile falls between two values. `quantile_cont` interpolates between them, and `quantile_disc` returns one of the values, so the median of 1, 2, 3 and 10 is 2.5 or 2:

<SqlLogicTest id="analytics/analytical-sql/quantile_kinds" />

PostgreSQL's syntax for these percentiles works too: `percentile_cont(0.9) WITHIN GROUP (ORDER BY amount)` is `quantile_cont(amount, 0.9)`, and `percentile_disc` is `quantile_disc`:

<SqlLogicTest id="analytics/analytical-sql/percentile" />

[Approximate aggregates](../reference/sql/functions/aggregates.md#approximate-aggregates) lists `approx_top_k` and `reservoir_quantile` too, and [statistical aggregates](../reference/sql/functions/aggregates.md#statistical-aggregates) the exact ones, such as `median` and `mode`.

## More analytics

- [Time series](./time-series.md) matches each row with the latest earlier value of another table using `ASOF JOIN`.
- [Samples](../reference/sql/select/sampling.md) run a query on part of the rows of a table, for a quick look at large data.
- [SCD Type 2 in SQL](./upserts-and-history.md) keeps every version of a changing row with the dates it was valid, using `MERGE INTO`.
- [Scheduled jobs](./scheduled-jobs.md) keep summary tables up to date and delete old rows on a schedule.
- [Performance](./performance/index.md) explains how to make analytical queries faster.
