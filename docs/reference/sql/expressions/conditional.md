---
redirect_from:
    - /docs/sql/expressions/case
    - /docs/sql/expressions/try
title: Conditional expressions
description: "Pick a value by condition with CASE, if and switch, and use TRY to get NULL for the rows where an expression fails."
sidebar_position: 2
split: headings
---

import RailroadDiagram from "@site/src/components/RailroadDiagram";
import RailroadSource from "./conditional_diagram.js";
import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

In SQL, a switch statement is written as a `CASE` expression. It compares a value with each `WHEN` and returns the result of the first one that matches:

<SqlLogicTest id="reference/sql/expressions/conditional/switch_case" />

To test conditions, such as ranges, leave out the value after `CASE`. The first condition that is true selects the result:

<SqlLogicTest id="reference/sql/expressions/conditional/case_when" />

`CASE` returns a value, so it can stand wherever a query takes one: in the select list, in `ORDER BY` or inside an aggregate function. [`if`](#if-for-a-single-condition) and [`switch`](#switch-expression) are short forms for simple cases. [`TRY`](#try) returns `NULL` for the rows where an expression fails.

## CASE syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

```sql
CASE value
    WHEN match THEN result
    [ WHEN match THEN result ... ]
    [ ELSE default ]
END

CASE
    WHEN condition THEN result
    [ WHEN condition THEN result ... ]
    [ ELSE default ]
END
```

- The `WHEN` clauses are checked from top to bottom. The first one that matches selects the result, and the rest are skipped, so `CASE` needs no `break`.
- `ELSE` gives the result when nothing matches. [Without `ELSE`](#case-without-else), it is `NULL`.
- `END` is required. `AS` after it names the column.

The examples below use this table:

<SqlLogicTest id="reference/sql/expressions/conditional/orders" />

## Compare a value or test a condition

`CASE value WHEN match` is short for a condition with `=`. Both columns of this query give the same result:

<SqlLogicTest id="reference/sql/expressions/conditional/both_forms" />

The value can be a column or any expression, such as `lower(customer)`. Text must match exactly, including the letter case.

Each `WHEN` takes one value. A list of values is a syntax error:

<SqlLogicTest id="reference/sql/expressions/conditional/several_values_error" />

Use a condition with `IN` for several values. `AND` and `OR` combine conditions:

<SqlLogicTest id="reference/sql/expressions/conditional/several_values" />

A row can match several conditions, and the first one wins. Put the narrower condition first: `total >= 100` before `total >= 30`. The other way around, a total of 120.00 would be `medium`.

## CASE without ELSE

A row that matches no `WHEN` gets `NULL`:

<SqlLogicTest id="reference/sql/expressions/conditional/without_else" />

## NULL in CASE

`WHEN NULL` never matches, because a comparison with `NULL` is never true. Test for it with `IS NULL`:

<SqlLogicTest id="reference/sql/expressions/conditional/null_value" />

A condition that returns `NULL` counts as not true, and the next `WHEN` is checked.

`CASE` can also compare several columns at once. It compares rows as whole values, so a `NULL` field matches another `NULL` field:

<SqlLogicTest id="reference/sql/expressions/conditional/several_columns" />

As a condition, `(customer, status) = ('Cleo', NULL)` is never true. [Row comparisons](./operators.md#row-comparisons) gives the rules of `=`.

## Type of a CASE result

All results of a `CASE` need a common type. An integer and a `NUMERIC` [combine](./casting.md#combination-casting) into a `NUMERIC`. Text and a number have no common type, so this query fails:

<SqlLogicTest id="reference/sql/expressions/conditional/mixed_types_error" />

Cast the number to `TEXT`:

<SqlLogicTest id="reference/sql/expressions/conditional/mixed_types_cast" />

With a text column in place of `'free'`, the error is `Cannot mix values of type VARCHAR and DECIMAL(8,2) in CASE expression`. The same cast fixes it.

## Avoid division by zero with CASE

One row with zero items makes `total / items` fail for the whole query, with a `Division by zero` error. `CASE` computes a result only for the rows that select it, so the division skips this row:

<SqlLogicTest id="reference/sql/expressions/conditional/division_by_zero" />

[`nullif`](../functions/utility.md#nullifa-b) is shorter when the result for these rows can be `NULL`: `total / nullif(items, 0)`. So is [`TRY`](#try): `TRY(total / items)`.

Aggregate functions and subqueries are computed before `CASE` selects a result. `CASE WHEN min(items) > 0 THEN avg(total / items) END` fails with the same error. Put the `CASE` inside the aggregate function:

<SqlLogicTest id="reference/sql/expressions/conditional/aggregate" />

## Sort rows in a custom order with CASE

Give each value a number in `ORDER BY`:

<SqlLogicTest id="reference/sql/expressions/conditional/order_by" />

## Group rows into ranges with CASE

Name the `CASE` expression and group by that name:

<SqlLogicTest id="reference/sql/expressions/conditional/group_by" />

## Count and sum rows by condition

A `CASE` inside an aggregate function selects the rows that it counts or adds up. This turns values into columns:

<SqlLogicTest id="reference/sql/expressions/conditional/conditional_totals" />

`count` skips `NULL`, so its `CASE` has no `ELSE`. The [`FILTER` clause](../select/index.md#filter-clause) is a shorter form: `count(*) FILTER (WHERE status = 'shipped')`. [`PIVOT`](../statements/pivot.md) makes a column for each value.

## Update rows by condition

An `UPDATE` with a `CASE` can set a different value in each row:

<SqlLogicTest id="reference/sql/expressions/conditional/update" />

`ELSE status` keeps the other rows as they are. Without `ELSE`, the [`UPDATE`](../statements/update.md) sets them to `NULL`.

## IF for a single condition

`if(condition, a, b)` is short for `CASE WHEN condition THEN a ELSE b END`. Many programming languages write this as `condition ? a : b`:

<SqlLogicTest id="reference/sql/expressions/conditional/if" />

When the condition is `NULL`, the result is `b`.

## SWITCH with a map of values {#switch-expression}

`switch(value, cases)` is another way to write `CASE value WHEN`. It takes a [`MAP`](../types/map.md) from values to results. The optional third argument is the result when no key of the map matches:

<SqlLogicTest id="reference/sql/expressions/conditional/switch_map" />

Keys and results must be constants: numbers, text or booleans. All keys need the same type, and so do all results. A column in the map is an error:

<SqlLogicTest id="reference/sql/expressions/conditional/switch_map_error" />

Use `CASE` when a result comes from a column, and for other types such as dates. The default can be a column that has the type of the results.

## TRY

`TRY(expression)` returns `NULL` for each row where the expression fails on that row's values. The other rows keep their results, and the query runs to the end.

`TRY` catches the errors a value causes: SQLSTATE class `22` (`data_exception`, such as a failed conversion, an overflow or a division by zero), `54000` (`program_limit_exceeded`, such as a string over the [size limit](../../limits.md)) and `42846` (`cannot_coerce`). Any other error, such as a missing privilege or a cancelled query, fails the query as it does without `TRY`.

<DocCallout type="tip">
`TRY` works like [`TRY_CAST`](./casting.md#try_cast) for any expression. `TRY_CAST` catches only a failed conversion, and `TRY` catches an error anywhere in the expression it wraps.
</DocCallout>

<a id="examples"></a>

Each query below fails as it is, and returns `NULL` with `TRY` around the expression.

### Casting

#### Without `TRY`

<SqlLogicTest id="reference/sql/expressions/conditional/example_001" />

#### With `TRY`

<SqlLogicTest id="reference/sql/expressions/conditional/example_002" />

### Integer Overflow

#### Without `TRY`

<SqlLogicTest id="reference/sql/expressions/conditional/example_003" />

#### With `TRY`

<SqlLogicTest id="reference/sql/expressions/conditional/example_004" />

### Casting Multiple Rows

#### Without `TRY`

One value that doesn't convert fails the whole query:

<SqlLogicTest id="reference/sql/expressions/conditional/example_005" />

#### With `TRY`

Only the row with that value gets `NULL`:

<div className="docs-table-centered">

<SqlLogicTest id="reference/sql/expressions/conditional/example_006" />

</div>

### Limitations

`TRY` can't wrap a volatile function such as `random()`, an aggregate function or a [scalar subquery](./subqueries.md#scalar-subquery). Each of them fails with an error:

<SqlLogicTest id="reference/sql/expressions/conditional/example_007" />

## Differences from PostgreSQL

- PostgreSQL has no `if`, `switch` and `TRY`. `CASE` works in both databases.
- PostgreSQL takes only a `BOOLEAN` as a condition. SereneDB also takes a number, and `0` is false:

<SqlLogicTest id="reference/sql/expressions/conditional/condition_types" />

- PostgreSQL rejects a query with a text constant that doesn't fit the type of the other results, such as `'free'` beside a number. SereneDB reports the error when a row selects this result.
