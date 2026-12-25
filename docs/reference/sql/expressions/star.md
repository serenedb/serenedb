---
redirect_from:
    - /docs/sql/expressions/star
title: "Star Expression: SELECT *, EXCLUDE and COLUMNS"
sidebar_label: Star Expression
description: "Select all columns with * and drop or change some with EXCLUDE, REPLACE and RENAME. Apply one expression to many columns with COLUMNS and UNPACK."
split: headings
sidebar_position: 5
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './star.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

In a `SELECT` list, `*` stands for every column that the `FROM` clause produces.

<SqlLogicTest id="reference/sql/expressions/star/example_001" />

### `TABLE.*` and `STRUCT.*`

A table name in front of the star limits it to the columns of that table.

<SqlLogicTest id="reference/sql/expressions/star/example_002" />

A struct in front of the star turns each key of the struct into a column of its own. That helps when an earlier step builds a struct whose keys you don't know in advance, or when a query has to work with whatever keys a struct holds. Structs are covered on the [`STRUCT` data type](../types/struct-and-row.md) and [`STRUCT` functions](../functions/struct.md) pages.

Here the struct `st` has the keys `x`, `y` and `z`:

<SqlLogicTest id="reference/sql/expressions/star/example_003" />

A struct that an expression in parentheses returns, such as a function call, expands the same way, written `(expression).*` as in PostgreSQL. SereneDB evaluates the expression once per row, however many columns it expands to:

<SqlLogicTest id="reference/sql/expressions/star/example_027" />

### `EXCLUDE` Clause

`EXCLUDE` drops the listed columns from the star.

<SqlLogicTest id="reference/sql/expressions/star/example_004" />

### `REPLACE` Clause

`REPLACE` puts other expressions in place of the listed columns: `expression AS column` replaces `column`, at its position and under its name.

<SqlLogicTest id="reference/sql/expressions/star/example_005" />

### `RENAME` Clause

`RENAME` gives the listed columns other names.

<SqlLogicTest id="reference/sql/expressions/star/example_006" />

### Column Filtering via Pattern Matching Operators

A [pattern matching operator](../functions/pattern-matching.md) after the star keeps the columns whose names match the pattern. `LIKE`, `ILIKE` and `GLOB` take the same patterns as they do on text:

<SqlLogicTest id="reference/sql/expressions/star/example_007" />

<SqlLogicTest id="reference/sql/expressions/star/example_008" />

On a star, `SIMILAR TO` takes a regular expression, and the `%` and `_` wildcards of its usual patterns don't apply. It matches anywhere in the column name, as `~` does. The regular expression operators `~` and `~*` work on a star as well:

<SqlLogicTest id="reference/sql/expressions/star/example_009" />

Each operator has a negated form, such as `NOT LIKE`, `NOT SIMILAR TO` or `!~`, which keeps the columns whose names don't match:

<SqlLogicTest id="reference/sql/expressions/star/example_010" />

The pattern has to be a constant. A column, a subquery or an expression such as `'co' || 'l%'` in its place fails with `Pattern applied to a star expression must be a constant`.

## `COLUMNS` Expression

`COLUMNS` picks columns as a star does, and the expression around it then runs on each picked column. Each result is a column of its own:

<SqlLogicTest id="reference/sql/expressions/star/example_011" />

The star inside `COLUMNS` takes the clauses of a star, such as `REPLACE` and `EXCLUDE`:

<SqlLogicTest id="reference/sql/expressions/star/example_012" />

One expression can hold several `COLUMNS` expressions when they all hold the same star expression:

<SqlLogicTest id="reference/sql/expressions/star/example_013" />

With different ones, such as `COLUMNS('id') + COLUMNS(*)`, the query fails with `Multiple different STAR/COLUMNS in the same expression are not supported`.

### `COLUMNS` Expression in a `WHERE` Clause

In a `WHERE` clause, the condition is tested on each picked column, and a row passes only when it holds for all of them, as if the tests were joined with `AND`.

<SqlLogicTest id="reference/sql/expressions/star/example_014" />

For a row to pass when the condition holds for any column, as with `OR`, `UNPACK` the tests into the variadic `greatest` function.

<SqlLogicTest id="reference/sql/expressions/star/example_015" />

### `COLUMNS` Expression in `DISTINCT ON`

In a [`DISTINCT ON`](../select/index.md#distinct-on-clause) clause, `COLUMNS` chooses the columns that make rows distinct by a pattern:

<SqlLogicTest id="reference/sql/expressions/star/example_016" />

### Regular Expressions in a `COLUMNS` Expression

The pattern matching operators don't work inside `COLUMNS`. It takes a regular expression instead, written as a string constant where the star would go:

<SqlLogicTest id="reference/sql/expressions/star/example_017" />

### Renaming Columns with Regular Expressions in a `COLUMNS` Expression

The alias of a `COLUMNS` expression can use the text that each capture group of the regular expression matched, which renames the columns it picks. The groups count from 1: `\1` is the first group, and `\0` is the whole original column name.

To keep the first three letters of each column name:

<SqlLogicTest id="reference/sql/expressions/star/example_018" />

To take a colon (`:`) out of the middle of each column name:

<SqlLogicTest id="sql/expressions/star/regex_rename_colon/example_019" />

To put the original column name into the alias of an expression:

<SqlLogicTest id="reference/sql/expressions/star/example_020" />

### `COLUMNS` Lambda Function

`COLUMNS` also takes a lambda function. SereneDB calls it with the name of each column of the `FROM` clause, and keeps the columns for which it returns true. The lambda can test the name with any expression, and its result has to convert to a boolean: a lambda that returns text such as `c || '_x'` fails with `Could not convert string ... to BOOL`. To rename the columns it keeps, use `\0` in the alias, as with a regular expression.

<SqlLogicTest id="reference/sql/expressions/star/example_021" />

### `COLUMNS` List

`COLUMNS` also takes a list of column names.

<SqlLogicTest id="reference/sql/expressions/star/example_022" />

## Unpacking a `COLUMNS` Expression

`UNPACK` around a `COLUMNS` expression passes the picked columns to the enclosing expression as separate arguments, the way [iterable unpacking in Python](https://peps.python.org/pep-3132/) does.

Without `UNPACK`, the enclosing expression runs once for each column, and each run gives a column of its own:

<SqlLogicTest id="reference/sql/expressions/star/example_023" />

With `UNPACK`, the columns become the arguments of a single call of the enclosing expression, `coalesce` here, and the result is one column:

<SqlLogicTest id="reference/sql/expressions/star/example_024" />

When `UNPACK` applies directly to the `COLUMNS` expression, with no operation in between, a `*` can replace it, the same short form [Python uses](https://peps.python.org/pep-3132/):

<SqlLogicTest id="reference/sql/expressions/star/example_025" />

<DocCallout type="attention">
With an operation between them, such as the `+ 1` below, the `*` form fails. Write `UNPACK` there: `greatest(UNPACK(COLUMNS(*) + 1))` returns 4 for these values.

<SqlLogicTest id="reference/sql/expressions/star/example_026" />
</DocCallout>
