---
redirect_from:
    - /docs/sql/query_syntax/qualify
    - /docs/sql/query_syntax/window
title: WINDOW and QUALIFY
description: "Name a window once with the WINDOW clause and reuse it in several window functions, and keep rows by a window function's result with QUALIFY."
sidebar_position: 4
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import QualifyRailroadSource from './window-and-qualify.diagram.js';
import WindowRailroadSource from './window-and-qualify.window.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

## `WINDOW` clause

The `WINDOW` clause gives a name to a window, which [window functions](../functions/window.md) then use with `OVER name`. When several window functions in a query share the same window, the window is written only once.

## `QUALIFY` clause

The `QUALIFY` clause keeps only the rows for which a condition on [window functions](../functions/window.md) is true. It does for window functions what [`HAVING`](index.md#having) does for the aggregates of a [`GROUP BY`](index.md#group-by-and-having-clauses).

Without `QUALIFY`, such a filter needs a subquery or a [`WITH` clause](with.md) around the query, just as a filter on aggregates would without `HAVING`. The last of the examples below shows the `WITH` form.

Filtering on a row number keeps the values computed by the inner query. For example, if it selects `price * 10 AS amount` and `row_number() OVER (ORDER BY price) AS rn`, the outer query's `WHERE rn = 1` returns the lowest price multiplied by ten as `amount`.

`QUALIFY` filters on window *functions*. It does not need a `WINDOW` clause: that clause only saves writing the same window more than once.

In a `SELECT` statement, `QUALIFY` comes after the `WINDOW` clause, if there is one, and before [`ORDER BY`](index.md#order-by).

[Analytical SQL](../../../analytics/analytical-sql.md#filter-rows-with-qualify) uses `QUALIFY` to keep the top customers of each region.

## Examples

### Named windows

The window `w` is defined once and used by both `rank()` and `dense_rank()`, so both rank the employees by salary within each department without repeating `OVER (...)`:

<SqlLogicTest id="reference/sql/select/window-and-qualify/window_001" />

### Filtering with `QUALIFY`

All of these queries return the two top scorers of each team.

The window function is written in the `QUALIFY` clause. The `player_rank` column only shows the rank next to each row:

<SqlLogicTest id="reference/sql/select/window-and-qualify/example_001" />

The window function is written in the select list, and `QUALIFY` refers to its alias:

<SqlLogicTest id="reference/sql/select/window-and-qualify/example_002" />

The window function is written in the `QUALIFY` clause and uses a window from the `WINDOW` clause:

<SqlLogicTest id="reference/sql/select/window-and-qualify/example_003" />

The window function is written in the select list and uses a window from the `WINDOW` clause:

<SqlLogicTest id="reference/sql/select/window-and-qualify/example_004" />

The same result with a `WITH` clause and no `QUALIFY`:

<SqlLogicTest id="reference/sql/select/window-and-qualify/example_005" />

## Syntax

### `WINDOW`

<RailroadDiagram source={WindowRailroadSource} production="rrdiagram" />

### `QUALIFY`

<RailroadDiagram source={QualifyRailroadSource} production="rrdiagram" />
