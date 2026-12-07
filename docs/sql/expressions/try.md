---
title: TRY
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The `TRY` expression ensures that errors caused by the input rows in the child (scalar) expression result in `NULL` for those rows, instead of causing the query to throw an error.

<DocCallout type="tip">
The `TRY` expression was inspired by the [`TRY_CAST` expression](../../sql/expressions/cast/index.md#try_cast).
</DocCallout>

## Examples

The following calls return errors when invoked without the `TRY` expression.
When they are wrapped into a `TRY` expression, they return `NULL`:

### Casting

#### Without `TRY`

<SqlLogicTest id="sql/expressions/try/example_001" />

#### With `TRY`

<SqlLogicTest id="sql/expressions/try/example_002" />

### Integer Overflow

#### Without `TRY`

<SqlLogicTest id="sql/expressions/try/example_003" />

#### With `TRY`

<SqlLogicTest id="sql/expressions/try/example_004" />

### Casting Multiple Rows

#### Without `TRY`

<SqlLogicTest id="sql/expressions/try/example_005" />

#### With `TRY`

<div className="docs-table-centered">

<SqlLogicTest id="sql/expressions/try/example_006" />

</div>

## Detecting Errors

`has_error(expr)` returns `true` for the rows where `TRY(expr)` returns `NULL` because of an error, and `false` for all others. It tells an error from an expression that is `NULL`:

<div className="docs-table-centered">

<SqlLogicTest id="sql/expressions/try/has_error" />

</div>

## Subqueries

`TRY` around a [scalar subquery](../../sql/expressions/subqueries/index.md#scalar-subquery) covers the errors of the expression that the subquery selects and of the arguments of its aggregate functions:

<SqlLogicTest id="sql/expressions/try/subquery" />

An error in another clause of the subquery still fails the query, and so does a result of more than one row.

## Limitations

`TRY` cannot contain a volatile function, an aggregate function, or a subquery after `EXISTS`, `IN`, `ANY` or `ALL`. The first two limitations apply to `has_error` as well.
For example:

<SqlLogicTest id="sql/expressions/try/example_007" />
