---
redirect_from:
    - /docs/sql/expressions
title: "Expressions: values, operators and functions"
description: "An expression computes a value in a SQL statement. This page lists the kinds of expressions in SereneDB SQL and links to the pages that describe them."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

An expression is a part of a statement that computes a value. The simplest expressions are a constant, such as `42` or `'lamp'`, and a column name. Operators and function calls combine expressions into larger ones, so an expression can be as simple or as complex as a query needs.

Expressions appear in many parts of a statement, such as the `SELECT` list, `WHERE` and `ORDER BY`. This query computes a sale price from two columns with arithmetic and function calls, and filters the rows by it:

<SqlLogicTest id="reference/sql/expressions/index/sale_price" />

## Kinds of expressions

| Expression | Described in |
| --- | --- |
| Constants, such as `42`, `'lamp'` and `NULL` | [Literal types](../../../sql/data_types/literal_types.md) |
| Comparison operators, `IN` and logical operators | [Operators](operators.md) |
| `CAST`, `::` and `TRY_CAST` | [Casting](casting.md) |
| `COLLATE` | [Collations](collations.md) |
| `CASE` | [CASE expression](../../../sql/expressions/case/index.md) |
| `*` and `COLUMNS(...)` | [Star expression](../../../sql/expressions/star/index.md) |
| Subqueries and `EXISTS` | [Subqueries](../../../sql/expressions/subqueries/index.md) |
| `TRY` | [TRY](../../../sql/expressions/try.md) |
| Function calls | [SQL functions](../../../sql/functions/index.md) |
| Aggregate functions, such as `sum` | [Aggregate functions](../../../sql/functions/aggregates/index.md) |
| Window functions, such as `row_number() OVER (...)` | [Window functions](../../../sql/functions/window_functions/index.md) |
| Lambda functions | [Lambda functions](../../../sql/functions/lambda.md) |
