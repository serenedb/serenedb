---
title: "Comparisons: operators, BETWEEN and IS NULL"
sidebar_label: Comparisons
description: "SQL comparison operators such as =, <> and <, and how each one treats NULL. Compare rows, use IS DISTINCT FROM, and test ranges with BETWEEN."
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

## Comparison Operators

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

The table below shows the standard comparison operators.
Whenever either of the input arguments is `NULL`, the output of the comparison is `NULL`.

| Operator     | Description              | Example       | Result  |
| :----------- | :----------------------- | :------------ | :------ |
| `<`          | less than                | `2 < 3`       | `true`  |
| `>`          | greater than             | `2 > 3`       | `false` |
| `<=`         | less than or equal to    | `2 <= 3`      | `true`  |
| `>=`         | greater than or equal to | `4 >= NULL`   | `NULL`  |
| `=` or `==`  | equal                    | `NULL = NULL` | `NULL`  |
| `<>` or `!=` | not equal                | `2 <> 2`      | `false` |

The table below shows the standard distinction operators.
These operators treat `NULL` values as equal.

| Operator               | Description                 | Example                          | Result |
| :--------------------- | :-------------------------- | :------------------------------- | :----- |
| `IS DISTINCT FROM`     | not equal, including `NULL` | `2 IS DISTINCT FROM NULL`        | `true` |
| `IS NOT DISTINCT FROM` | equal, including `NULL`     | `NULL IS NOT DISTINCT FROM NULL` | `true` |

### Row Comparisons

Two row constructors of the same length, such as `ROW(a, b)` or `(a, b)`, compare element by element. `=` is `false` when any pair of elements differs, `true` when every pair is equal, and `NULL` otherwise: `ROW(NULL, 1) = ROW(1, 2)` is `false`, while `ROW(NULL, 1) = ROW(NULL, 1)` is `NULL`; `<>` is the reverse. `<`, `<=`, `>` and `>=` compare the pairs from left to right and stop at the first pair that differs; the elements after it are not evaluated, so an error or a `nextval` call in them does not happen for that row. For these four, a `NULL` element makes the result `NULL` unless an earlier pair already decides it: `ROW(1, 2) < ROW(1, NULL)` is `NULL`, while `ROW(1, NULL) < ROW(2, 1)` is `true`. `IS [NOT] DISTINCT FROM` compares two rows treating `NULL` elements as equal. `BETWEEN` compares a row constructor with both bounds element by element; `BETWEEN SYMMETRIC` compares it with its bounds as values. A pair of elements that are themselves rows compares as values, with two `NULL` fields equal: `ROW(ROW(1, NULL)) = ROW(ROW(1, NULL))` is `true`.

### Combination Casting

When performing comparison on different types, SereneDB performs [Combination Casting](../../../sql/data_types/typecasting.md#combination-casting).
These casts were introduced to make interactive querying more convenient and are in line with the casts performed by several programming languages but are often not compatible with PostgreSQL's behavior. For example, the following expressions evaluate and return `true` in SereneDB but fail in PostgreSQL.

<SqlLogicTest id="sql/expressions/comparison_operators/index/example_001" hideResult />


<DocCallout type="tip">
It is not possible to enforce stricter type-checking for SereneDB's comparison operators. If you require stricter type-checking, consider creating a [macro](../../../sql/statements/create_macro/index.md) with the [`typeof` function](../../../sql/functions/utility.md#typeofexpression).
</DocCallout>

## `BETWEEN` and `IS [NOT] NULL`

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

Besides the standard comparison operators there are also the `BETWEEN` and `IS (NOT) NULL` operators. These behave much like operators, but have special syntax mandated by the SQL standard. They are shown in the table below.

Note that `BETWEEN` and `NOT BETWEEN` are only equivalent to the examples below in the cases where both `a`, `x` and `y` are of the same type, as `BETWEEN` will cast all of its inputs to the same type.

| Predicate                | Description                                       |
| :----------------------- | :------------------------------------------------ |
| `a BETWEEN x AND y`      | equivalent to `x <= a AND a <= y`                 |
| `a NOT BETWEEN x AND y`  | equivalent to `x > a OR a > y`                    |
| `expression IS NULL`     | `true` if expression is `NULL`, `false` otherwise |
| `expression ISNULL`      | alias for `IS NULL` (non-standard)                |
| `expression IS NOT NULL` | `false` if expression is `NULL`, `true` otherwise |
| `expression NOTNULL`     | alias for `IS NOT NULL` (non-standard)            |

<DocCallout type="tip">
For the expression `BETWEEN x AND y`, `x` is used as the lower bound and `y` is used as the upper bound. Therefore, if `x > y`, the result will always be `false`.
</DocCallout>
