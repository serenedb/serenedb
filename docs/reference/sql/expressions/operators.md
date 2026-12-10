---
redirect_from:
    - /docs/sql/expressions/comparison_operators
    - /docs/sql/expressions/logical_operators
    - /docs/sql/expressions/in
    - /docs/sql/expressions
title: "Operators: comparisons, BETWEEN, IN, AND, OR and NOT"
description: "Compare values with comparison operators and BETWEEN, test membership with IN, ANY and ALL, and combine conditions with AND, OR and NOT. Shows what each operator returns for NULL."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Operators compare values and combine conditions. This page covers the comparison operators, the membership tests `IN`, `ANY` and `ALL`, and the logical operators `AND`, `OR` and `NOT`. They return `BOOLEAN` values, so they can filter rows in `WHERE`:

<SqlLogicTest id="reference/sql/expressions/operators/filter" />

## Comparison operators

| Operator | `true` when the left value is |
| --- | --- |
| `=` or `==` | equal to the right value |
| `<>` or `!=` | not equal to the right value |
| `<` | less than the right value |
| `<=` | less than or equal to the right value |
| `>` | greater than the right value |
| `>=` | greater than or equal to the right value |

A comparison with `NULL` on either side returns `NULL`, and so does `NULL = NULL`. To test for `NULL`, use [`IS NULL`](#is-null-is-true-and-is-false) or [`IS DISTINCT FROM`](#is-distinct-from):

<SqlLogicTest id="reference/sql/expressions/operators/comparisons" />

Comparisons don't chain. Combine them with `AND`:

<SqlLogicTest id="reference/sql/expressions/operators/chained" />

Two values of different types are cast to a common type before they are compared, as described in [Casting](./casting.md#comparisons).

### Order of values

Numbers compare by value, whatever their types, and dates and times in time order. `false` is less than `true`.

Text compares by its bytes, so upper-case letters come before lower-case ones. Letter case and trailing spaces count. A [collation](collations.md) sets other rules:

<SqlLogicTest id="reference/sql/expressions/operators/text_order" />

`NaN` equals `NaN` and is greater than every other number, infinity included:

<SqlLogicTest id="reference/sql/expressions/operators/nan" />

Lists compare element by element, and a list that ends first is the smaller one. Structs compare field by field. Inside a list or a struct, two `NULL` values are equal, and `NULL` is greater than any other value:

<SqlLogicTest id="reference/sql/expressions/operators/nested" />

## IS DISTINCT FROM

`a IS DISTINCT FROM b` works like `a <> b`, and `a IS NOT DISTINCT FROM b` like `a = b`. Both treat two `NULL` values as equal and never return `NULL`:

<SqlLogicTest id="reference/sql/expressions/operators/distinct_from" />

## BETWEEN

`x BETWEEN low AND high` is the same as `x >= low AND x <= high`. `NOT BETWEEN` returns the opposite. When `low` is greater than `high`, no value is in the range. `BETWEEN SYMMETRIC` puts the two bounds in order first:

<SqlLogicTest id="reference/sql/expressions/operators/between" />

In `BETWEEN` and `NOT BETWEEN`, a `NULL` value or bound gives `NULL`, unless the other bound decides the result alone: `5 BETWEEN 6 AND NULL` is `false`, because `5` is less than `6`. `BETWEEN ASYMMETRIC` is the same as `BETWEEN`.

For timestamps, a bound without a time of day means midnight at the start of that day. To include all of the last day, compare with `<` and the next day:

<SqlLogicTest id="reference/sql/expressions/operators/between_timestamps" />

## IS NULL, IS TRUE and IS FALSE

These tests return `true` or `false`, never `NULL`:

| Test | `true` when the value is |
| --- | --- |
| `IS NULL` or `ISNULL` | `NULL` |
| `IS NOT NULL` or `NOTNULL` | not `NULL` |
| `IS TRUE` | `true` |
| `IS NOT TRUE` | `false` or `NULL` |
| `IS FALSE` | `false` |
| `IS NOT FALSE` | `true` or `NULL` |
| `IS UNKNOWN` | `NULL` |
| `IS NOT UNKNOWN` | not `NULL` |

For a `NULL` value, `x = TRUE` is `NULL`, while `x IS TRUE` is `false`:

<SqlLogicTest id="reference/sql/expressions/operators/null_tests" />

## Row comparisons

Two rows of the same length, written `(a, b)` or `ROW(a, b)`, compare pair by pair:

- `=` is `false` when a pair differs, `true` when all pairs are equal, and `NULL` otherwise. `<>` returns the opposite.
- The ordering operators, such as `<`, compare the pairs from left to right, and the first pair that differs decides. When a pair with a `NULL` comes before any pair that differs, the result is `NULL`.
- `IS DISTINCT FROM` and `IS NOT DISTINCT FROM` treat `NULL` elements as equal.
- `BETWEEN` compares the row with each bound.

<SqlLogicTest id="reference/sql/expressions/operators/rows" />

The ordering operators skip the pairs after the deciding one, so an error in those pairs doesn't happen. A row inside a row compares as one value, with its `NULL` fields equal. Rows of different lengths can't be compared.

A row comparison selects the rows that come after a known key, for example to read a table one page at a time:

<SqlLogicTest id="reference/sql/expressions/operators/keyset" />

## IN

`x IN (a, b, ...)` is `true` when `x` equals one of the values. When none matches, it is `NULL` if the values include a `NULL`, and `false` otherwise. A `NULL` value of `x` gives `NULL`.

`x NOT IN (...)` is the same as `NOT (x IN (...))`. So when the values include a `NULL`, `NOT IN` never returns `true`, and `WHERE x NOT IN (...)` keeps no rows:

<SqlLogicTest id="reference/sql/expressions/operators/in_values" />

### IN with a subquery

With a subquery, `IN` tests the values that the subquery returns. The subquery must return one column:

<SqlLogicTest id="reference/sql/expressions/operators/in_subquery" />

A `NULL` among the returned values has the same effect as in a list of values. [Subqueries](../../../sql/expressions/subqueries/index.md) describes the other tests on subqueries.

### IN with a list value

When the right side is a list value, written in brackets or read from a list column, `IN` tests whether the list contains `x`. `NULL` elements don't count, so the result is `true` or `false`. It is `NULL` only when `x` or the list is `NULL`:

<SqlLogicTest id="reference/sql/expressions/operators/in_list_column" />

### IN with a map or text

When the right side is a `MAP`, `IN` tests its keys. When it is text, `IN` tests whether the text contains `x`, as [`contains`](../../../sql/functions/text.md#containsstring-search_string) does:

<SqlLogicTest id="reference/sql/expressions/operators/in_map_and_text" />

## ANY, SOME and ALL

`x op ANY (array)`, where `op` is a comparison operator, is `true` when the comparison holds for at least one element of the array. `x op ALL (array)` is `true` when it holds for every element. `SOME` is another name for `ANY`.

A `NULL` element gives `NULL` when the other elements don't decide the result. In this, `= ANY` differs from `IN` with a list value:

<SqlLogicTest id="reference/sql/expressions/operators/any_all" />

`ANY` and `ALL` also take a subquery in place of the array.

## AND, OR and NOT

`AND` returns `false` when either side is `false`, `true` when both sides are `true`, and `NULL` otherwise. `OR` returns `true` when either side is `true`, `false` when both sides are `false`, and `NULL` otherwise. `NOT` returns the opposite value, and `NULL` for `NULL`:

<SqlLogicTest id="reference/sql/expressions/operators/truth_table" />

An operand of another type is cast to `BOOLEAN` with the rules of an explicit cast. A number is `true` unless it is zero, and text must hold one of the words of [Boolean type](../types/boolean.md#write-boolean-values):

<SqlLogicTest id="reference/sql/expressions/operators/logical_casts" />

## Operator precedence

Operators with a higher precedence apply first. From the highest to the lowest:

| Precedence | Operators |
| --- | --- |
| 1 | `::` |
| 2 | `^` and `**` |
| 3 | `*`, `/`, `//` and `%` |
| 4 | `+` and `-` |
| 5 | Other operators, such as text concatenation and `@>` |
| 6 | `BETWEEN`, `IN`, `LIKE`, `ILIKE` and `SIMILAR TO` |
| 7 | `=`, `<>`, `<`, `<=`, `>` and `>=` |
| 8 | `IS` tests, `ISNULL` and `NOTNULL` |
| 9 | `NOT` |
| 10 | `AND` |
| 11 | `OR` |

Arithmetic operators of the same precedence apply from left to right. In this example, `AND` applies before `OR`, and a comparison before `NOT`:

<SqlLogicTest id="reference/sql/expressions/operators/precedence" />

Use parentheses to apply operators in another order.

## Other operators

Operators that work on one kind of value are described with it:

- arithmetic, such as `+` and `%`: [Numeric functions](../../../sql/functions/numeric.md#numeric-operators)
- text concatenation with `||`: [Text functions](../../../sql/functions/text.md)
- pattern matching with `LIKE` and `SIMILAR TO`: [Pattern matching](../../../sql/functions/pattern_matching/index.md)
- lists, such as `@>` and `&&`: [List functions](../../../sql/functions/list.md)
- JSON access with `->` and `->>`: [JSON functions](../../../data_import_and_export/json/json_functions.md)
- full-text search with `@@`: [Full-text search](../../../sql/functions/search/full-text.md)
