---
redirect_from:
    - /docs/sql/functions/window_functions
title: "SQL window functions: OVER, PARTITION BY, frames"
sidebar_label: Window Functions
description: "SQL window functions in SereneDB: rank rows, compare with the previous row, compute running totals and moving averages, and filter with QUALIFY."
split: headings
sidebar_position: 2
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './window.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";
import useBaseUrl from "@docusaurus/useBaseUrl";

A [window function](https://en.wikipedia.org/wiki/Window_function_%28SQL%29) computes a value for each row from a set of related rows, its window, and returns every row instead of collapsing them into groups. Here `OVER (PARTITION BY store ORDER BY day)` gives each store's rows their own window, sorted by day, and `sum` adds up the revenue of the days so far:

<SqlLogicTest id="reference/sql/functions/window/running_total" />

Window functions come in three kinds: ranking functions such as `row_number` and `rank`, value functions that read another row of the window such as `lag`, `lead` and `first_value`, and every [aggregate function](./aggregates.md) followed by `OVER`. They are part of the SQL standard since [SQL:2003](https://en.wikipedia.org/wiki/SQL:2003), and most SQL databases have them.

Window functions are a large part of what an [OLAP database](https://serenedb.com/use-cases/olap-database) answers in SQL: rankings, running totals and period-over-period comparisons.

A window function has to see all the rows of its input before it returns the first one: it is a [blocking operator](../../../analytics/performance/index.md#blocking-operators), and on large inputs one of the operators that needs the most memory.

<a id="examples"></a>

The examples on this page use the daily revenue of two stores:

<SqlLogicTest id="reference/sql/functions/window/store_sales" />

## Rank rows (`row_number`, `rank`, `dense_rank`)

`row_number` numbers the rows of the window 1, 2, 3 and so on. `rank` and `dense_rank` give rows with equal values, called peers, the same number: after a tie `rank` skips numbers and `dense_rank` does not. Rank Lisbon's days by revenue:

<SqlLogicTest id="reference/sql/functions/window/rank" />

The two days with 150 tie for second place: `row_number` still tells them apart, `rank` continues at 4, `dense_rank` at 3. Rows that tie in the window's `ORDER BY` are numbered in no fixed order, so `row_number` also sorts by `day` here.

`ntile(n)` splits the window into `n` buckets of nearly equal size, `percent_rank` gives the relative rank from 0 to 1, and `cume_dist` the share of rows that sort before the current row or are its peers:

<SqlLogicTest id="reference/sql/functions/window/distribution" />

Without `ORDER BY` in the window, as in `row_number() OVER ()`, the rows are numbered in whatever order they arrive:

<SqlLogicTest id="reference/sql/functions/window/row_number_unordered" />

<DocCallout type="tip">

To number the rows of a table, the [`rowid` pseudocolumn](../select/index.md#row-ids) does it without a window function:

<SqlLogicTest id="reference/sql/functions/window/rowid" />

</DocCallout>

## Compare with the previous row (`lag`, `lead`)

`lag(expr)` returns `expr` from the row before the current one in the window, `lead(expr)` from the row after it. A second argument sets how many rows back or ahead to look, and a third the value to return when there is no such row, instead of `NULL`. The change of revenue from one row to the next is `revenue - lag(revenue)`. Porto has no row for March 5, so its March 6 is compared with March 4:

<SqlLogicTest id="reference/sql/functions/window/lag_lead" />

The third argument is converted to the type of `expr`, and a value that does not convert fails the query:

<SqlLogicTest id="reference/sql/functions/window/lag_default_cast" />

To skip `NULL` values when looking back, write `IGNORE NULLS` inside the parentheses, as shown in [Nulls](#nulls).

## Running totals and moving averages (frames)

An aggregate with `OVER` computes over the rows of the current row's frame. With `ORDER BY` in the window and no frame clause, the frame runs from the first row of the partition to the current row and its peers, so `sum` gives a running total, as in the first example on this page.

A frame clause sets the frame. `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` covers the current row and the two rows before it. `RANGE BETWEEN INTERVAL 2 DAYS PRECEDING AND CURRENT ROW` covers the rows whose `day` is at most two days before the current row's. The two give different averages for Porto, which has no row for March 5:

<SqlLogicTest id="reference/sql/functions/window/moving_average" />

On March 6, the three rows reach back to March 3, while the three days hold only March 4 and 6. [Framing](#framing) describes `ROWS`, `RANGE`, `GROUPS` and `EXCLUDE` in full.

## First and last values

`first_value(expr)` and `last_value(expr)` return `expr` from the first and the last row of the frame, and `nth_value(expr, n)` from its `n`-th row. With `ORDER BY` in the window the default frame ends at the current row and its peers, so `last_value` returns the value of the current row, or of its last peer when there are ties. To get the partition's last value on every row, give the frame an end of `UNBOUNDED FOLLOWING`:

<SqlLogicTest id="reference/sql/functions/window/first_last" />

`nth_value` returns `NULL` while the frame has fewer than `n` rows.

<a id="filtering-the-results-of-window-functions-using-qualify"></a>

## Filter on a window result (`QUALIFY`)

`WHERE` and `HAVING` are evaluated before window functions, so they cannot filter on a window function's result. The [`QUALIFY` clause](../select/window-and-qualify.md#qualify-clause) can, without a subquery or a [`WITH` clause](../select/with.md) around the query. Keep the best day of each store:

<SqlLogicTest id="reference/sql/functions/window/qualify" />

## Window functions vs `GROUP BY`

`GROUP BY` returns one row per group. A window function returns every row and adds the value computed over its window. The total revenue per store, as groups:

<SqlLogicTest id="reference/sql/functions/window/group_by" />

The same total next to each day, and each day's share of it:

<SqlLogicTest id="reference/sql/functions/window/share_of_total" />

Window functions are evaluated after `GROUP BY` and `HAVING`, so they can rank the groups themselves:

<SqlLogicTest id="reference/sql/functions/window/rank_groups" />

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

Window functions can be used in the `SELECT` list, in `ORDER BY` and in [`QUALIFY`](../select/window-and-qualify.md), which filters on their results:

<SqlLogicTest id="reference/sql/functions/window/order_by_window" />

`WHERE`, `GROUP BY` and `HAVING` are evaluated before them, so a window function in one of these clauses fails:

<SqlLogicTest id="reference/sql/functions/window/where_error" />

To share `OVER` specifications between functions, define them in the statement's [`WINDOW` clause](../select/window-and-qualify.md) and refer to them with `OVER ⟨window_name⟩`, as in [`WINDOW` clauses](#window-clauses).

## General-Purpose Window Functions

These functions exist only as window functions and always take an `OVER` clause. The functions that number [clusters](./geometry.md#clusters) of shapes and those that work on [coverages](./geometry.md#coverages) do so too, described on the page of geometry functions.

| Name                                                                                                                            | Description                                                                                                                                                           |
| :------------------------------------------------------------------------------------------------------------------------------ | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`cume_dist([ORDER BY ordering])`](#cume_distorder-by-ordering)                                                                 | Share of the partition's rows that sort before the current row or are its peers.                                                                                      |
| [`dense_rank()`](#dense_rank)                                                                                                   | Rank of the current row, with no gaps after ties: the number of its peer group.                                                                                       |
| [`fill(expr [ ORDER BY ordering])`](#fillexpr-order-by-ordering)                                                                | `expr`, with `NULL` values replaced by linear interpolation along the ordering.                                                                                       |
| [`first_value(expr[ ORDER BY ordering][ IGNORE NULLS])`](#first_valueexpr-order-by-ordering-ignore-nulls)                       | `expr` at the first row of the frame (the first non-`NULL` one with `IGNORE NULLS`).                                                                                  |
| [`lag(expr[, offset[, default]][ ORDER BY ordering][ IGNORE NULLS])`](#lagexpr-offset-default-order-by-ordering-ignore-nulls)   | `expr` at the row `offset` rows before the current one (1 by default), or `default` (`NULL` by default) when there is none.                                           |
| [`last_value(expr[ ORDER BY ordering][ IGNORE NULLS])`](#last_valueexpr-order-by-ordering-ignore-nulls)                         | `expr` at the last row of the frame (the last non-`NULL` one with `IGNORE NULLS`).                                                                                    |
| [`lead(expr[, offset[, default]][ ORDER BY ordering][ IGNORE NULLS])`](#leadexpr-offset-default-order-by-ordering-ignore-nulls) | `expr` at the row `offset` rows after the current one (1 by default), or `default` (`NULL` by default) when there is none.                                            |
| [`nth_value(expr, nth[ ORDER BY ordering][ IGNORE NULLS])`](#nth_valueexpr-nth-order-by-ordering-ignore-nulls)                  | `expr` at the `nth` row of the frame, counting from 1; `NULL` when the frame has no such row.                                                                         |
| [`ntile(num_buckets[ ORDER BY ordering])`](#ntilenum_buckets-order-by-ordering)                                                 | Bucket number from 1 to `num_buckets`, splitting the partition into buckets of nearly equal size.                                                                     |
| [`percent_rank([ORDER BY ordering])`](#percent_rankorder-by-ordering)                                                           | Relative rank of the current row, `(rank() - 1) / (rows in the partition - 1)`.                                                                                       |
| [`rank([ORDER BY ordering])`](#rankorder-by-ordering)                                                                           | Rank of the current row, with gaps after ties: the `row_number` of its first peer.                                                                                    |
| [`row_number([ORDER BY ordering])`](#row_numberorder-by-ordering)                                                               | Position of the current row in its partition, counting from 1.                                                                                                        |

Every function here except `dense_rank` takes an `ORDER BY` inside its parentheses. It sorts the rows of the frame for this function only, in place of the window's ordering: see [ORDER BY arguments](#order-by-arguments).

### `cume_dist([ORDER BY ordering])`

<div className="docs-table-properties">

| **Description** | The number of rows in the partition that sort before the current row or are its peers, divided by the number of rows in the partition. With an `ORDER BY` argument, it is computed within the frame, sorted by that ordering. |
| :--- | :--- |
| **Return type** | `DOUBLE` |
| **Example** | `cume_dist()` |

</div>

### `dense_rank()`

<div className="docs-table-properties">

| **Description** | The rank of the current row, where peers share a rank and the next rank follows without a gap; in other words, the number of the current row's peer group. |
| :--- | :--- |
| **Return type** | `BIGINT` |
| **Example** | `dense_rank()` |
| **Aliases** | `rank_dense()` |

</div>

### `fill(expr[ ORDER BY ordering])`

<div className="docs-table-properties">

| **Description** | Returns `expr`, with each `NULL` replaced by a value interpolated in a straight line between the nearest non-`NULL` values before and after it, using the sort values as the X axis. `NULL` values at either end of the partition are extrapolated from the nearest two values. `expr` and the sort value must support arithmetic, and the ordering must have exactly one key. Where no value can be computed, or it doesn't fit the type of `expr`, the `NULL` stays. |
| :--- | :--- |
| **Return type** | Same type as `expr` |
| **Example** | `fill(column)` |

</div>

### `first_value(expr[ ORDER BY ordering][ IGNORE NULLS])`

<div className="docs-table-properties">

| **Description** | Returns `expr` at the first row of the frame; with `IGNORE NULLS`, at the first row of the frame where `expr` is not `NULL`. With an `ORDER BY` argument, the first row is the first one of the frame sorted by that ordering. |
| :--- | :--- |
| **Return type** | Same type as `expr` |
| **Example** | `first_value(column)` |

</div>

### `lag(expr[, offset[, default]][ ORDER BY ordering][ IGNORE NULLS])`

<div className="docs-table-properties">

| **Description** | Returns `expr` at the row `offset` rows before the current row within the frame, counting only rows where `expr` is not `NULL` if `IGNORE NULLS` is given. When there is no such row, returns `default`, converted to the type of `expr`. `offset` and `default` are evaluated for each row, so they can depend on it. `offset` is 1 and `default` is `NULL` when omitted. With an `ORDER BY` argument, rows are counted in that ordering instead of the window's. |
| :--- | :--- |
| **Return type** | Same type as `expr` |
| **Example** | `lag(column, 3, 0)` |

</div>

### `last_value(expr[ ORDER BY ordering][ IGNORE NULLS])`

<div className="docs-table-properties">

| **Description** | Returns `expr` at the last row of the frame; with `IGNORE NULLS`, at the last row of the frame where `expr` is not `NULL`. With an `ORDER BY` argument, the last row is the last one of the frame sorted by that ordering. |
| :--- | :--- |
| **Return type** | Same type as `expr` |
| **Example** | `last_value(column)` |

</div>

### `lead(expr[, offset[, default]][ ORDER BY ordering][ IGNORE NULLS])`

<div className="docs-table-properties">

| **Description** | Returns `expr` at the row `offset` rows after the current row within the frame, counting only rows where `expr` is not `NULL` if `IGNORE NULLS` is given. When there is no such row, returns `default`, converted to the type of `expr`. `offset` and `default` are evaluated for each row, so they can depend on it. `offset` is 1 and `default` is `NULL` when omitted. With an `ORDER BY` argument, rows are counted in that ordering instead of the window's. |
| :--- | :--- |
| **Return type** | Same type as `expr` |
| **Example** | `lead(column, 3, 0)` |

</div>

### `nth_value(expr, nth[ ORDER BY ordering][ IGNORE NULLS])`

<div className="docs-table-properties">

| **Description** | Returns `expr` at the `nth` row of the frame, counting from 1 and, with `IGNORE NULLS`, only rows where `expr` is not `NULL`. Returns `NULL` when the frame has fewer rows. With an `ORDER BY` argument, rows are counted in that ordering instead of the window's. |
| :--- | :--- |
| **Return type** | Same type as `expr` |
| **Example** | `nth_value(column, 2)` |

</div>

### `ntile(num_buckets[ ORDER BY ordering])`

<div className="docs-table-properties">

| **Description** | Splits the partition into `num_buckets` buckets whose sizes differ by at most one row, and returns the current row's bucket, from 1 to `num_buckets`. With an `ORDER BY` argument, the buckets are formed within the frame, sorted by that ordering. |
| :--- | :--- |
| **Return type** | `BIGINT` |
| **Example** | `ntile(4)` |

</div>

### `percent_rank([ORDER BY ordering])`

<div className="docs-table-properties">

| **Description** | The relative rank of the current row, `(rank() - 1) / (rows in the partition - 1)`, which is 0 for the first peer group. With an `ORDER BY` argument, it is computed within the frame, sorted by that ordering. |
| :--- | :--- |
| **Return type** | `DOUBLE` |
| **Example** | `percent_rank()` |

</div>

### `rank([ORDER BY ordering])`

<div className="docs-table-properties">

| **Description** | The rank of the current row, where peers share a rank and the next rank skips the numbers they took; the same as the `row_number` of the current row's first peer. With an `ORDER BY` argument, it is computed within the frame, sorted by that ordering. |
| :--- | :--- |
| **Return type** | `BIGINT` |
| **Example** | `rank()` |

</div>

### `row_number([ORDER BY ordering])`

<div className="docs-table-properties">

| **Description** | The position of the current row in its partition, counting from 1. With an `ORDER BY` argument, it is computed within the frame, sorted by that ordering. |
| :--- | :--- |
| **Return type** | `BIGINT` |
| **Example** | `row_number()` |

</div>

## Aggregate Window Functions

Every [aggregate function](./aggregates.md) works as a window function when followed by `OVER`, with its optional [`FILTER` clause](../select/index.md#filter-clause). The aggregates `first` and `last` are the exception for `FILTER`: as window functions they run as `first_value` and `last_value`, which accept `IGNORE NULLS` but not `FILTER`:

<SqlLogicTest id="reference/sql/functions/window/first_filter_error" />

## DISTINCT Arguments

Aggregate window functions accept `DISTINCT` before their arguments, and then aggregate each distinct value once. The common case is `count(DISTINCT ...)`, but it works with any aggregate. For aggregates that duplicates cannot change, such as `min` and `max`, `DISTINCT` is accepted and has no effect. Count orders and distinct customers up to each day:

<SqlLogicTest id="reference/sql/functions/window/orders" />

<SqlLogicTest id="reference/sql/functions/window/distinct" />

## ORDER BY Arguments

Aggregate window functions accept an `ORDER BY` inside their parentheses, which can differ from the window's ordering, and sort the values by it before aggregating them. It matters for aggregates whose result depends on the order of their input, such as `mode`, `list` and `string_agg`, whose result is otherwise not deterministic; for the others it is accepted and has no effect. The most frequent product up to each day, with ties going to the most recent order:

<SqlLogicTest id="reference/sql/functions/window/order_by_argument" />

The SQL standard has no argument `ORDER BY` for the general-purpose window functions; SereneDB accepts it for all of them except `dense_rank`, and applies the ordering within the frame. With `first_value(day ORDER BY revenue DESC, day)`, each row gets the day with the highest revenue among the rows of its frame, the earliest one when several tie:

<SqlLogicTest id="reference/sql/functions/window/best_day" />

The window orders by `day`, so its default frame ends at the current row and its peers: `best_day_so_far` looks only at the days up to the current one. With `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` the frame is the whole partition, and `best_day` is the same on every row of a store.

The argument `ORDER BY` follows the arguments without a comma. `dense_rank` rejects it:

<SqlLogicTest id="reference/sql/functions/window/dense_rank_order_by" />

## Nulls

The general-purpose functions that accept `IGNORE NULLS` respect `NULL` values unless it is given; `RESPECT NULLS` says so explicitly. Both go inside the parentheses, after the arguments. With `IGNORE NULLS`, `lag` and `last_value` return the last known value:

<SqlLogicTest id="reference/sql/functions/window/readings" />

<SqlLogicTest id="reference/sql/functions/window/nulls" />

[Aggregate window functions](#aggregate-window-functions) skip `NULL` values: the running `sum` stays at its last value on the rows where `temp` is `NULL`. They accept neither `IGNORE NULLS` nor `RESPECT NULLS`:

<SqlLogicTest id="reference/sql/functions/window/aggregate_ignore_nulls_error" />

`list` and its aliases are the exception: they keep `NULL` values, and a `FILTER` leaves them out:

<SqlLogicTest id="reference/sql/functions/window/list_filter" />

## Evaluation

A window function splits its input into independent _partitions_, sorts each partition by the window's _ordering_, and computes a value for each row from the rows around it. Some functions need only the partition and the ordering. Others, all aggregates among them, also use a _frame_: a range of rows before (_preceding_) and after (_following_) the _current row_. The range is counted in _rows_, as a _range_ of values of the ordering key, or in _groups_ of rows with equal sort values.

The diagram in [Syntax](#syntax) gives the full grammar, and this figure shows how partition, ordering and frame relate:

<img src={useBaseUrl("/images/framing-light.png")} alt="The Window Computation Environment" title="Figure 1: The Window Computation Environment" className="lightmode-img" />
<img src={useBaseUrl("/images/framing-dark.png")} alt="The Window Computation Environment" title="Figure 1: The Window Computation Environment" className="darkmode-img" />

### Partition and Ordering

`PARTITION BY` splits the rows into partitions that are computed separately; a function never sees rows of another partition. Without `PARTITION BY`, all rows form one partition.

`ORDER BY` is optional too. Without it, the results of the [general-purpose window functions](#general-purpose-window-functions) and of [order-sensitive aggregates](./aggregates.md#order-by-clause-in-aggregate-functions) are not well-defined, nor is the order in which a [frame](#framing) moves. All partitions are sorted by the same ordering.

`row_number` numbers each store's days, starting again at 1 for every store:

<SqlLogicTest id="reference/sql/functions/window/partition_order" />

The `ORDER BY` inside `OVER` sorts the rows for the function only. To return the rows in an order, the query needs its own `ORDER BY`.

### Framing

The frame of each row is given by its start and end: `UNBOUNDED PRECEDING`, `UNBOUNDED FOLLOWING`, `CURRENT ROW`, or a distance followed by `PRECEDING` or `FOLLOWING`, which counts in the order of the window's `ORDER BY`. With `ROWS` and `GROUPS` the distance is a whole number; with `RANGE` it is a value subtracted from or added to the current row's sort value. A frame that starts after it ends is an error:

<SqlLogicTest id="reference/sql/functions/window/frame_order_error" />

A `RANGE` frame with a distance takes exactly one ordering expression, and its type must support subtraction. With only `UNBOUNDED PRECEDING`, `UNBOUNDED FOLLOWING` and `CURRENT ROW` as bounds, it takes any ordering:

<SqlLogicTest id="reference/sql/functions/window/range_keys_error" />

The [`EXCLUDE` clause](#exclude-clause) removes the current row or its peers, the rows with the same sort value, from the frame.

Without a frame clause, the frame is the whole partition when the window has no `ORDER BY`, and `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` when it has one. As a bound, `CURRENT ROW` means the current row and its peers in `RANGE` and `GROUPS` frames, and only the current row in `ROWS` frames; in `EXCLUDE CURRENT ROW` it is always only the current row. So with the default frame, peers get the same running total:

<SqlLogicTest id="reference/sql/functions/window/peers" />

#### `ROWS` Framing

A `ROWS` frame counts rows. Sum each day's revenue with the row before and the row after it:

<SqlLogicTest id="reference/sql/functions/window/rows_frame" />

<img src={useBaseUrl("/images/blog/windowing/moving-sum.jpg")} alt="Moving SUM of three values" title="Figure 2: A moving SUM of three values"/>

At the first and last row of each store the sum has only two values: a frame stops at the edge of its partition.

#### `RANGE` Framing

A `RANGE` frame covers the rows whose sort value lies within a distance of the current row's. With dates, the distance is an interval, so a missing day leaves the frame smaller instead of reaching further back, as Porto's average for March 6 shows in [Running totals and moving averages](#running-totals-and-moving-averages-frames).

#### `GROUPS` Framing

With `GROUPS BETWEEN CURRENT ROW AND CURRENT ROW` or `RANGE BETWEEN CURRENT ROW AND CURRENT ROW`, each peer group has its own frame. An aggregate argument that must be constant within a frame, such as the number of values in `max(value, n)`, can differ between peer groups.

A `GROUPS` frame counts groups of peers: rows with the same `ORDER BY` value. Over both stores, ordered by `day`, `GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW` takes the current day and the day with data before it, however many rows each day has, without date arithmetic:

<SqlLogicTest id="reference/sql/functions/window/groups_frame" />

All rows of one day get the same value, because they are peers.

#### `EXCLUDE` Clause

`EXCLUDE` at the end of a frame clause removes rows around the current row from the frame. It is the way to compare a row with its neighbours. The average revenue of the days just before and after each day, without the day itself:

<SqlLogicTest id="reference/sql/functions/window/exclude" />

`EXCLUDE` takes one of four options:

-   `CURRENT ROW`: removes the current row.
-   `GROUP`: removes the current row and its peers, the rows with the same `ORDER BY` value.
-   `TIES`: removes the peers but keeps the current row, which leaves a gap on each side of it.
-   `NO OTHERS`: removes nothing, the default.

<SqlLogicTest id="reference/sql/functions/window/exclude_options" />

With `GROUPS CURRENT ROW` or `RANGE CURRENT ROW`, `EXCLUDE GROUP` leaves an empty frame. Every row gets zero for `count(*)` and `NULL` for `max(value, n)`.

`EXCLUDE` applies to aggregate window functions and to `first_value`, `last_value` and `nth_value`, with the aggregates `first` and `last` among them.

### `WINDOW` Clauses

Each `OVER (...)` in a `SELECT` is computed on its own. When several functions use the same window, the [`WINDOW` clause](../select/window-and-qualify.md#window-clause) names it once, and the functions refer to it with `OVER name`. Functions that share a window also share the work of partitioning and sorting the rows, which makes the query faster. The clause can define several windows, separated by commas, and one window can build on another by naming it before its own frame:

<SqlLogicTest id="reference/sql/functions/window/named_windows" />

The [`SELECT` statement](../select/index.md) shows where `WINDOW` goes among `WHERE`, `GROUP BY` and the other clauses.

### Box and Whisker Queries

Statistical aggregates such as `quantile_cont` work over moving frames like any other aggregate, and are built to compute efficiently as the frame moves. With `min`, `max` and the quartiles over the same window, one query returns the data for a moving box-and-whisker plot:

<SqlLogicTest id="reference/sql/functions/window/box_whisker" />
