---
redirect_from:
    - /docs/sql/functions/enum
title: "ENUM functions in SQL: list the values of an enum type"
sidebar_label: Enum Functions
description: "Get all values of an SQL enum type with enum_range, its first or last value, the values between two others, and the position of a value with enum_code."
split: headings
sidebar_position: 12
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

An `ENUM` is a type with a fixed list of text values, such as the states of an order. [Enum type](../types/enum.md) shows how to create one and use it in a table, and [CREATE TYPE](../statements/create-type.md) has the syntax. The functions on this page return the values of such a type. `enum_range` returns all of them:

<SqlLogicTest id="reference/sql/functions/enum/list_values" />

| Function | Result |
| --- | --- |
| [`enum_range(value)`](#enum_rangeenum) | All values of the type, as a list |
| [`enum_range_boundary(first, last)`](#enum_range_boundaryenum-enum) | The values from `first` to `last`, as a list |
| [`enum_first(value)`](#enum_firstenum) | The first value of the type |
| [`enum_last(value)`](#enum_firstenum) | The last value of the type |
| [`enum_code(value)`](#enum_codeenum_value) | The position of the value in the type, starting at 0 |

`enum_range`, `enum_first` and `enum_last` look only at the type of the argument. `NULL::order_status` is enough, and a column of the type works too. Text without a cast to the type is an error:

<SqlLogicTest id="reference/sql/functions/enum/text_argument_error" />

The results are text, except the number that `enum_code` returns. Cast them to the enum type to sort or compare them in the order of the type.

## enum_range: list all values of an enum type {#enum_rangeenum}

`enum_range(value)` returns a list with the values in the order of the type's definition. [`unnest`](../select/unnest.md) turns the list into rows:

<SqlLogicTest id="reference/sql/functions/enum/values_as_rows" />

Without the cast to `order_status`, the rows are in alphabetical order.

Join the list with a table to count the rows of each value. Values without rows are counted as 0:

<SqlLogicTest id="reference/sql/functions/enum/count_per_value" />

To test whether a text is one of the values, use `'lost' = ANY(enum_range(NULL::order_status))`.

<a id="enum_lastenum"></a>

## enum_first and enum_last: the first and last value {#enum_firstenum}

`enum_first(value)` returns the first value of the type, and `enum_last(value)` the last one:

<SqlLogicTest id="reference/sql/functions/enum/first_and_last" />

For a row of `orders`, `status = enum_last(status)` is true when the order has reached the last status.

## enum_range_boundary: the values between two others {#enum_range_boundaryenum-enum}

`enum_range_boundary(first, last)` returns the values from `first` to `last`, both included. `NULL` as the first argument means the start of the type, and `NULL` as the second argument its end:

<SqlLogicTest id="reference/sql/functions/enum/value_range" />

- Use constants for both arguments. For a list that depends on a column, use [`enum_code`](#enum_codeenum_value).
- Cast both values to the same enum type. A plain `NULL` is allowed for one of them.
- The list is empty when `first` comes after `last`.

To find the rows with a value in a range, compare the column, as in `WHERE status >= 'paid'::order_status`. [Ordering of enums](../types/enum.md#ordering-of-enums) describes these comparisons.

## enum_code: the position of an enum value {#enum_codeenum_value}

`enum_code(value)` returns the position of a value in its type as a number. The first value has the code 0, and the code of `NULL` is `NULL`. Positions in a list start at 1, so the next value of the type is at the code plus 2:

<SqlLogicTest id="reference/sql/functions/enum/value_codes" />

In the same way, `enum_range(status)[enum_code(status)::INTEGER + 1:]` is the list of all values from the status of the row to the end.

Cast the code to `INTEGER` before you calculate with it. Codes have an unsigned type, and a result below 0 is an error:

<SqlLogicTest id="reference/sql/functions/enum/code_below_zero" />

A code depends on the order in the type's definition. Store the enum value itself in a table, and use the code only inside a query.

## Differences from PostgreSQL enum functions {#postgresql}

- `enum_first`, `enum_last` and `enum_range` return values of the enum type in PostgreSQL, and text in SereneDB.
- The form `enum_range(first, last)` with two arguments is called `enum_range_boundary(first, last)`.
- PostgreSQL has no `enum_code`.

As in PostgreSQL, the catalog table `pg_enum` holds the values of all enum types:

<SqlLogicTest id="reference/sql/functions/enum/values_in_catalog" />
