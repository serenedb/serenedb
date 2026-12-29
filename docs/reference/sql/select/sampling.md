---
redirect_from:
    - /docs/sql/query_syntax/sample
    - /docs/sql/samples
    - /docs/preview/sql/samples
    - /docs/stable/sql/samples
title: "SAMPLE and TABLESAMPLE: query random rows"
sidebar_label: Sampling
description: "Run a query on random rows of a table with USING SAMPLE or TABLESAMPLE, by row count or percent, with the reservoir, bernoulli or system method."
sidebar_position: 7
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './sampling.diagram.js';
import ClauseRailroadSource from './sampling.clause.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

A sample is a random subset of rows. A query over a sample reads less data, so it runs faster and returns an approximate answer. Samples are also a quick way to look at a dataset while exploring it.

`USING SAMPLE` samples the result of the whole `FROM` clause: after its joins, and before `WHERE`, grouping and aggregates. `TABLESAMPLE` samples one item of the `FROM` clause, such as a table or a subquery, before any join. Both are described under [Table samples](#table-samples).

## Examples

The examples use these tables:

<SqlLogicTest id="reference/sql/select/sampling/setup" />

A sample of exactly 25 rows. A size in rows uses the `reservoir` method:

<SqlLogicTest id="reference/sql/select/sampling/sample_rows" />

A sample of *about* 10% of the rows. A size in percent uses the `system` method:

<SqlLogicTest id="reference/sql/select/sampling/system_percent" />

<DocCallout type="attention">

On a table of fewer than about 10,000 rows, use `bernoulli` for a percentage: it decides for each row on its own. The number of rows still varies from run to run, but an empty sample is much less likely. For exactly 10% of the rows, rounded, use `reservoir`.

</DocCallout>

About 10% of the rows, with the `bernoulli` method:

<SqlLogicTest id="reference/sql/select/sampling/bernoulli_percent" />

Exactly 10% of the rows, rounded, with the `reservoir` method:

<SqlLogicTest id="reference/sql/select/sampling/reservoir_percent" />

Exactly 50 rows with the `reservoir` method and the seed 100:

<SqlLogicTest id="reference/sql/select/sampling/reservoir_seed" />

About 20% of the rows with the `system` method and the seed 377:

<SqlLogicTest id="reference/sql/select/sampling/system_seed" />

Exactly 10 rows of a subquery:

<SqlLogicTest id="reference/sql/select/sampling/subquery_sample" />

`USING SAMPLE` is applied before `WHERE`, so this query takes 10 rows from the whole table and then keeps those of sensor 2. It returns at most 10 rows, and usually far fewer:

<SqlLogicTest id="reference/sql/select/sampling/before_where" />

10 rows of `readings`, taken **before** the join. Each reading has two owners, so the join returns 20 rows:

<SqlLogicTest id="reference/sql/select/sampling/before_join" />

10 rows taken **after** the join, from its result:

<SqlLogicTest id="reference/sql/select/sampling/after_join" />

## Syntax

The `USING SAMPLE` clause of a `SELECT`:

<RailroadDiagram source={ClauseRailroadSource} production="rrdiagram" />

Sample options in full, with `TABLESAMPLE`:

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

There are three sampling methods: `reservoir`, `bernoulli` and `system`. Without a method, a size in rows uses `reservoir` and a size in percent uses `system`. Each method is described [below](#sampling-methods).

The *sample size* says how many rows to take. Give it as a percentage, `10%` or `10 PERCENT`, or as a number of rows, `10` or `10 ROWS`. Every method takes a percentage. `reservoir` and `system` also take a number of rows, and `bernoulli` gives an error. `system` returns at most that many rows, and can return fewer, for example from a subquery with a `WHERE` clause. Inside the parentheses of `system (10)` and `bernoulli (10)`, a number without a unit is a percentage:

<SqlLogicTest id="reference/sql/select/sampling/bare_number_percent" />

<SqlLogicTest id="reference/sql/select/sampling/rows_need_reservoir" />

A sample changes from run to run, in a prepared statement too, *unless* you give a seed, with `REPEATABLE (seed)` or as the second value in the parentheses. Even with a seed, the sample is the same only when the query runs on one thread (`SET threads = 1`); with more threads it can differ. There are two exceptions. A `system` sample given as a percentage with a seed and taken directly from a SereneDB table or from Parquet files is the same with any number of threads, because a single thread reads the table to take it. That makes it slower on a large table. A sample with a seed of a subquery that ends in an `ORDER BY` on unique keys is the same with any number of threads too.

## Sampling methods

### `reservoir`

`reservoir` returns *exactly* the requested number of rows, or exactly the requested share of the rows. Its result size never varies, which sets it apart from `system` and `bernoulli`.

It holds the whole sample in memory while the query runs, so its cost grows with the sample size, and it grows faster when the query runs on many threads. Use it for small samples, and avoid it for percentages of large tables.

<DocCallout type="bestPractice">

Avoid `reservoir` with large sample sizes when you can: the whole sample must fit in memory.

</DocCallout>

### `bernoulli`

`bernoulli` takes only a percentage. Each row is kept with a probability equal to that percentage, independently of the others. On average the sample holds the requested share of the rows, but its size varies between runs.

It costs nothing extra when the query runs on many threads.

### `system`

`system` works like `bernoulli`, but keeps or drops whole blocks of 2,048 adjacent rows at once in place of single rows. This is faster than `bernoulli`.

The average sample size is still the requested share of the rows, but its variance is 2,048 times that of `bernoulli`, so it varies far more between runs. On a table of fewer than about 10,000 rows, `system` can return no rows or every row, even for `50 PERCENT`.

## Table samples

`TABLESAMPLE` takes the same options as `USING SAMPLE` and works the same way, with one difference: it samples the item of the `FROM` clause it follows, directly, while `USING SAMPLE` samples the result of the whole `FROM` clause. The difference shows when the query has joins. The item can be a table, a subquery, a table function, a `VALUES` list or a join in parentheses. A `LATERAL` subquery or table function gives an error.

`TABLESAMPLE` after a table gives the same result as a subquery on that table with `USING SAMPLE`. These two queries both sample `readings` **before** the join:

<SqlLogicTest id="reference/sql/select/sampling/before_join" />

<SqlLogicTest id="reference/sql/select/sampling/before_join_subquery" />

This query samples **after** the join, from the joined rows:

<SqlLogicTest id="reference/sql/select/sampling/after_join" />
