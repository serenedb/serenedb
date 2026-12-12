---
redirect_from:
    - /docs/sql/data_types/nulls
title: "NULL in SQL: IS NULL, IS NOT NULL and COALESCE"
sidebar_label: NULL Values
description: "Find rows with IS NULL or IS NOT NULL and replace NULL with coalesce. See what NULL does in comparisons, NOT IN, aggregates, sorts and constraints."
split: headings
sidebar_position: 16
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`NULL` stands for a value that is missing or unknown. To find the rows where a column has no value, write `WHERE column IS NULL`. To find the rows where it has one, write `WHERE column IS NOT NULL`:

<SqlLogicTest id="reference/sql/types/nulls/find_null" />

A condition with `= NULL` or `<> NULL` finds no rows at all, as [Compare with NULL](#compare-with-null) explains. `ISNULL` and `NOTNULL` are short forms of the two tests.

`psql` prints a `NULL` as an empty cell. The command `\pset null NULL` makes it visible.

## Store NULL values {#store-null}

A column of any type can hold `NULL`. `INSERT` writes it when the list of values says `NULL`, and when a column without a default value is left out:

<SqlLogicTest id="reference/sql/types/nulls/insert_null" />

A column declared `NOT NULL` or `PRIMARY KEY` rejects it:

<SqlLogicTest id="reference/sql/types/nulls/not_null_error" />

An empty string is a value, so `'' IS NULL` is `false`. The same holds for a JSON `null`, and for a list, struct or row that has only `NULL` elements. In PostgreSQL, `ROW(NULL, NULL) IS NULL` is `true`.

In files, [`COPY`](../statements/copy.md#null-values) has an option for the text that stands for `NULL`.

## Compare with NULL {#compare-with-null}

A comparison with `NULL` returns `NULL`, even `NULL = NULL`. `IS NULL` always returns `true` or `false`:

<SqlLogicTest id="reference/sql/types/nulls/compare_with_null" />

`WHERE` keeps the rows for which its condition is `true`, so it drops a row when the condition is `NULL`. That is why `discount <> 10` leaves out the customers without a discount. `IS DISTINCT FROM` is like `<>`, except that `NULL` counts as different from every other value:

<SqlLogicTest id="reference/sql/types/nulls/distinct_from" />

`IS NOT DISTINCT FROM` is like `=`, except that two `NULL` values count as equal. Use it when a query parameter can be `NULL`. [IS DISTINCT FROM](../expressions/operators.md#is-distinct-from) describes both.

Two more places compare with `=`:

- A join with `ON a.discount = b.discount` doesn't match rows whose `discount` is `NULL`.
- `CASE discount WHEN NULL THEN ...` never takes that branch. Write `CASE WHEN discount IS NULL THEN ...`.

## NULL in AND, OR and NOT {#null-and-and--or}

`AND` with a `NULL` is `false` when the other side is `false`. `OR` with a `NULL` is `true` when the other side is `true`. In all other cases the result is `NULL`, and so is `NOT NULL`. [AND, OR and NOT](../expressions/operators.md#and-or-and-not) has the full table.

## NULL in IN and NOT IN {#null-and-in--not-in}

`NOT IN` never returns `true` when the values include a `NULL`. One order without a customer is enough to make the first query empty. `NOT EXISTS` finds the customers without orders:

<SqlLogicTest id="reference/sql/types/nulls/not_in" />

You can also keep the `NULL` values out of the subquery with `WHERE customer_id IS NOT NULL`. `IN` still finds the values that match. [IN](../expressions/operators.md#in) describes its result when nothing matches, and how it treats a list value.

## Replace NULL with coalesce and ifnull {#coalesce}

[`coalesce`](../../../sql/functions/utility.md#coalesceexpr-) takes any number of values and returns the first one that isn't `NULL`. When all of them are `NULL`, it returns `NULL`:

<SqlLogicTest id="reference/sql/types/nulls/coalesce" />

`ifnull(a, b)` is `coalesce` with exactly two values.

All values of `coalesce` need a common type. Cast a number to `TEXT` to replace its `NULL` with a word:

<SqlLogicTest id="reference/sql/types/nulls/coalesce_types" />

[`nullif(a, b)`](../../../sql/functions/utility.md#nullifa-b) turns a value into `NULL`. It returns `NULL` when `a` equals `b`, and `a` otherwise. Use it to store an empty string as `NULL`:

<SqlLogicTest id="reference/sql/types/nulls/nullif" />

## NULL in functions and operators {#null-and-functions}

Most functions and operators return `NULL` when one of their arguments is `NULL`, as `cos(NULL)` and `5 + NULL` do. Some skip it:

- `coalesce` and `ifnull`, described above
- `concat` and `concat_ws`, while the operator `||` returns `NULL`
- `greatest` and `least`, which return `NULL` only when all arguments are `NULL`

<SqlLogicTest id="reference/sql/types/nulls/functions" />

[`num_nulls`](../../../sql/functions/utility.md#num_nullsvalue-) returns how many of its arguments are `NULL`.

## NULL in aggregate functions {#null-and-aggregate-functions}

Most aggregate functions ignore `NULL` values. `avg` divides by the number of values it has seen, so a missing discount doesn't count as zero. `count(*)` counts rows, and `count(column)` counts values, so the difference is the number of `NULL` values:

<SqlLogicTest id="reference/sql/types/nulls/aggregates" />

When there are no values, `count` returns `0`. Most other aggregate functions, such as `sum`, return `NULL`:

<SqlLogicTest id="reference/sql/types/nulls/aggregate_without_values" />

Some functions don't ignore `NULL`:

- `array_agg` and `list` put it into the list. `json_agg` writes it as `null`.
- `first`, also called `arbitrary`, and `last` return the value of one row, which can be `NULL`.

Leave the `NULL` values out with a [`FILTER` clause](../../../sql/query_syntax/filter/index.md), or use `any_value`, which returns the first value that isn't `NULL`:

<SqlLogicTest id="reference/sql/types/nulls/aggregates_with_null" />

Some [window functions](../functions/window.md#nulls), such as `lag` and `last_value`, skip `NULL` values with `IGNORE NULLS`. [`SUMMARIZE`](../../../sql/statements/summarize.md) shows the percentage of `NULL` values in each column of a table.

## NULL in ORDER BY, GROUP BY and DISTINCT {#sort-and-group}

`ORDER BY` puts `NULL` values last, with `ASC` and with `DESC`. PostgreSQL puts them first with `DESC`. `NULLS FIRST` and `NULLS LAST` set the position in a query, and the setting [`default_null_order`](../../../sql/query_syntax/orderby/index.md#null-order-modifier) changes the default:

<SqlLogicTest id="reference/sql/types/nulls/sort_order" />

`GROUP BY` puts all `NULL` values into one group:

<SqlLogicTest id="reference/sql/types/nulls/group_by" />

`DISTINCT` and `UNION` keep one `NULL`. `count(DISTINCT discount)` doesn't count it.

## NULL in UNIQUE and CHECK constraints {#constraints}

A `UNIQUE` column can hold any number of `NULL` values, and a `CHECK` constraint accepts a row when its condition is `NULL`:

<SqlLogicTest id="reference/sql/types/nulls/constraints" />

PostgreSQL's `UNIQUE NULLS NOT DISTINCT` is not supported.

Add [`NOT NULL`](../constraints.md#not-null-constraint) to a column to require a value. This fails while the column holds a `NULL`, so replace the `NULL` values first:

<SqlLogicTest id="reference/sql/types/nulls/set_not_null" />

## Type of NULL {#type-of-null}

`NULL` fits every type, so it needs no cast in an `INSERT` or a comparison. `CREATE TABLE ... AS` is different: a column made from a plain `NULL` can hold only `NULL`. Cast it to the type that the column needs:

<SqlLogicTest id="reference/sql/types/nulls/typed_null" />

Without the cast, the `INSERT` fails with `Unimplemented type for cast (VARCHAR -> "NULL")`. PostgreSQL gives such a column the type `text`.
