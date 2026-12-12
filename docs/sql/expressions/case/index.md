---
title: "SQL CASE expression: switch case, CASE WHEN and IF"
sidebar_label: CASE Expression
description: "Write a switch in SQL as a CASE expression: compare a value with CASE x WHEN, or test conditions with CASE WHEN. Shows what NULL and a missing ELSE do."
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

In SQL, a switch statement is written as a `CASE` expression. It compares a value with each `WHEN` and returns the result of the first one that matches:

<SqlLogicTest id="sql/expressions/case/index/switch_case" />

To test conditions, such as ranges, leave out the value after `CASE`. The first condition that is true selects the result:

<SqlLogicTest id="sql/expressions/case/index/case_when" />

`CASE` returns a value, so it can stand wherever a query takes one: in the select list, in `ORDER BY` or inside an aggregate function. [`if`](#if-for-a-single-condition) and [`switch`](#switch-expression) are short forms for simple cases.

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

<SqlLogicTest id="sql/expressions/case/index/orders" />

## Compare a value or test a condition

`CASE value WHEN match` is short for a condition with `=`. Both columns of this query give the same result:

<SqlLogicTest id="sql/expressions/case/index/both_forms" />

The value can be a column or any expression, such as `lower(customer)`. Text must match exactly, including the letter case.

Each `WHEN` takes one value. A list of values is a syntax error:

<SqlLogicTest id="sql/expressions/case/index/several_values_error" />

Use a condition with `IN` for several values. `AND` and `OR` combine conditions:

<SqlLogicTest id="sql/expressions/case/index/several_values" />

A row can match several conditions, and the first one wins. Put the narrower condition first: `total >= 100` before `total >= 30`. The other way around, a total of 120.00 would be `medium`.

## CASE without ELSE

A row that matches no `WHEN` gets `NULL`:

<SqlLogicTest id="sql/expressions/case/index/without_else" />

## NULL in CASE

`WHEN NULL` never matches, because a comparison with `NULL` is never true. Test for it with `IS NULL`:

<SqlLogicTest id="sql/expressions/case/index/null_value" />

A condition that returns `NULL` counts as not true, and the next `WHEN` is checked.

`CASE` can also compare several columns at once. It compares rows as whole values, so a `NULL` field matches another `NULL` field:

<SqlLogicTest id="sql/expressions/case/index/several_columns" />

As a condition, `(customer, status) = ('Cleo', NULL)` is never true. [Row comparisons](../../../reference/sql/expressions/operators.md#row-comparisons) gives the rules of `=`.

## Type of a CASE result

All results of a `CASE` need a common type. An integer and a `NUMERIC` [combine](../../../reference/sql/expressions/casting.md#combination-casting) into a `NUMERIC`. Text and a number have no common type, so this query fails:

<SqlLogicTest id="sql/expressions/case/index/mixed_types_error" />

Cast the number to `TEXT`:

<SqlLogicTest id="sql/expressions/case/index/mixed_types_cast" />

With a text column in place of `'free'`, the error is `Cannot mix values of type VARCHAR and DECIMAL(8,2) in CASE expression`. The same cast fixes it.

## Avoid division by zero with CASE

One row with zero items makes `total / items` fail for the whole query, with a `Division by zero` error. `CASE` computes a result only for the rows that select it, so the division skips this row:

<SqlLogicTest id="sql/expressions/case/index/division_by_zero" />

[`nullif`](../../functions/utility.md#nullifa-b) is shorter when the result for these rows can be `NULL`: `total / nullif(items, 0)`.

Aggregate functions and subqueries are computed before `CASE` selects a result. `CASE WHEN min(items) > 0 THEN avg(total / items) END` fails with the same error. Put the `CASE` inside the aggregate function:

<SqlLogicTest id="sql/expressions/case/index/aggregate" />

## Sort rows in a custom order with CASE

Give each value a number in `ORDER BY`:

<SqlLogicTest id="sql/expressions/case/index/order_by" />

## Group rows into ranges with CASE

Name the `CASE` expression and group by that name:

<SqlLogicTest id="sql/expressions/case/index/group_by" />

## Count and sum rows by condition

A `CASE` inside an aggregate function selects the rows that it counts or adds up. This turns values into columns:

<SqlLogicTest id="sql/expressions/case/index/conditional_totals" />

`count` skips `NULL`, so its `CASE` has no `ELSE`. The [`FILTER` clause](../../query_syntax/filter/index.md) is a shorter form: `count(*) FILTER (WHERE status = 'shipped')`. [`PIVOT`](../../../reference/sql/statements/pivot.md) makes a column for each value.

## Update rows by condition

An `UPDATE` with a `CASE` can set a different value in each row:

<SqlLogicTest id="sql/expressions/case/index/update" />

`ELSE status` keeps the other rows as they are. Without `ELSE`, the [`UPDATE`](../../../reference/sql/statements/update.md) sets them to `NULL`.

## IF for a single condition

`if(condition, a, b)` is short for `CASE WHEN condition THEN a ELSE b END`. Many programming languages write this as `condition ? a : b`:

<SqlLogicTest id="sql/expressions/case/index/if" />

When the condition is `NULL`, the result is `b`.

## SWITCH with a map of values {#switch-expression}

`switch(value, cases)` is another way to write `CASE value WHEN`. It takes a [`MAP`](../../../reference/sql/types/map.md) from values to results. The optional third argument is the result when no key of the map matches:

<SqlLogicTest id="sql/expressions/case/index/switch_map" />

Keys and results must be constants: numbers, text or booleans. All keys need the same type, and so do all results. A column in the map is an error:

<SqlLogicTest id="sql/expressions/case/index/switch_map_error" />

Use `CASE` when a result comes from a column, and for other types such as dates. The default can be a column that has the type of the results.

## Differences from PostgreSQL

- PostgreSQL has no `if` and `switch` functions. `CASE` works in both databases.
- PostgreSQL takes only a `BOOLEAN` as a condition. SereneDB also takes a number, and `0` is false:

<SqlLogicTest id="sql/expressions/case/index/condition_types" />

- PostgreSQL rejects a query with a text constant that doesn't fit the type of the other results, such as `'free'` beside a number. SereneDB reports the error when a row selects this result.
