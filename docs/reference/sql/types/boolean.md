---
redirect_from:
    - /docs/sql/data_types/boolean
title: "Boolean type: TRUE, FALSE and NULL"
description: "BOOLEAN, also written BOOL, holds true, false or NULL for unknown. Write values with TRUE, FALSE or strings such as 'yes' and 'off', and combine them with AND, OR and NOT."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`BOOLEAN`, also written `BOOL`, is the type of truth values. A `BOOLEAN` value is `true`, `false`, or `NULL` when the value is unknown. Comparisons return `BOOLEAN` values, and a comparison with `NULL` returns `NULL`:

<SqlLogicTest id="reference/sql/types/boolean/comparisons" />

## Write BOOLEAN values

The keywords `TRUE` and `FALSE` write the two values. A string converts to `BOOLEAN` when it holds one of these words:

| Value | Strings |
| --- | --- |
| `true` | `true`, `yes`, `on`, `t`, `y`, `1` |
| `false` | `false`, `no`, `off`, `f`, `n`, `0` |

Letter case doesn't matter, and whitespace around the word is ignored. The first letters of a word are enough when no other word starts with them, such as `tr` for `true` or `of` for `off`:

<SqlLogicTest id="reference/sql/types/boolean/strings" />

Any other string fails to convert. `o` fails because both `on` and `off` start with it:

<SqlLogicTest id="reference/sql/types/boolean/string_error" />

## Read BOOLEAN values

Query results show `BOOLEAN` values as `t` and `f`. A cast to text gives `true` and `false`:

<SqlLogicTest id="reference/sql/types/boolean/output" />

## Convert numbers to BOOLEAN

A number cast to `BOOLEAN` is `false` when it is zero and `true` otherwise. In the other direction, `true` casts to `1` and `false` to `0`:

<SqlLogicTest id="reference/sql/types/boolean/numbers" />

## Filter rows with WHERE

`WHERE` and `HAVING` keep a row only when their condition is `true`. A condition that is `false` or `NULL` drops the row. In this table, the third task has no value in `done`:

<SqlLogicTest id="reference/sql/types/boolean/tasks" />

A `BOOLEAN` column can be the whole condition:

<SqlLogicTest id="reference/sql/types/boolean/where" />

`NOT done` is `NULL` for the third task, so `WHERE NOT done` drops that row too:

<SqlLogicTest id="reference/sql/types/boolean/where_not" />

To also keep the rows where the value is `NULL`, test it with `IS NOT TRUE`:

<SqlLogicTest id="reference/sql/types/boolean/where_is_not_true" />

<a id="conjunctions"></a>

## AND, OR and NOT

`AND` is `true` when both sides are `true`, and `OR` is `true` when at least one side is. When a side is `NULL`, the result is `NULL`, except when the other side alone decides it: `false AND NULL` is `false`, and `true OR NULL` is `true`.

<SqlLogicTest id="reference/sql/types/boolean/and" />

<SqlLogicTest id="reference/sql/types/boolean/or" />

`NOT` turns `true` into `false` and `false` into `true`. `NOT NULL` is `NULL`:

<SqlLogicTest id="reference/sql/types/boolean/not" />

<a id="expressions"></a>

[Operators](../expressions/operators.md#and-or-and-not) covers operands of other types and the order in which operators apply.

## IS TRUE, IS FALSE and IS UNKNOWN

`IS TRUE`, `IS FALSE` and `IS UNKNOWN` test a `BOOLEAN` value. Their result is `true` or `false`, even for `NULL`. `IS UNKNOWN` is `true` for `NULL`, and each test has an `IS NOT` form:

<SqlLogicTest id="reference/sql/types/boolean/is" />

## Sort and compare BOOLEAN values

`false` is less than `true`, so an ascending sort puts `false` first:

<SqlLogicTest id="reference/sql/types/boolean/order" />

## Aggregate functions

These aggregate functions take a `BOOLEAN` argument and skip `NULL` values:

| Function | Aliases | Description |
| --- | --- | --- |
| `bool_and(arg)` | `every` | `true` when every `arg` is `true`, `false` when at least one is `false`. |
| `bool_or(arg)` | | `true` when at least one `arg` is `true`, `false` when every `arg` is `false`. |
| `count_if(arg)` | `countif` | The number of rows where `arg` is `true`. |

<SqlLogicTest id="reference/sql/types/boolean/aggregates" />
