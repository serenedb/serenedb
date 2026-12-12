---
title: "Lambda Functions: transform, filter and reduce lists"
sidebar_label: Lambda Functions
description: "Use lambda expressions with list_transform, list_filter and list_reduce to change, keep or combine list elements in SQL queries."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Lambda functions enable the use of more complex and flexible expressions in queries.
SereneDB supports several scalar functions that operate on [`LIST`s](../../sql/data_types/list.md) and
accept lambda functions as parameters
in the form `lambda ⟨parameter1⟩, ⟨parameter2⟩, ... : ⟨expression⟩`{:.language-sql .highlight}.
If the lambda function has only one parameter, then the parentheses can be omitted.
The parameters can have any names.
For example, the following are all valid lambda functions:

-   `lambda param : param > 1`{:.language-sql .highlight}
-   `lambda s : contains(concat(s, 'DB'), 'DB')`{:.language-sql .highlight}
-   `lambda acc, x : acc + x`{:.language-sql .highlight}

## Scalar Functions That Accept Lambda Functions

<!-- markdownlint-disable MD001 -->
<!-- markdownlint-disable MD056 -->

| Function                                                                                        | Description                                                                                                                                                                                                                                                                                                                                |
| :---------------------------------------------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`apply(list, lambda(x))`](#list_transformlist-lambdax)                                         | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`array_apply(list, lambda(x))`](#list_transformlist-lambdax)                                   | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`array_filter(list, lambda(x))`](#list_filterlist-lambdax)                                     | Alias for `list_filter`.                                                                                                                                                                                                                                                                                                                   |
| [`array_reduce(list, lambda(x, y)[, initial_value])`](#list_reducelist-lambdax-y-initial_value) | Alias for `list_reduce`.                                                                                                                                                                                                                                                                                                                   |
| [`array_transform(list, lambda(x))`](#list_transformlist-lambdax)                               | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`filter(list, lambda(x))`](#list_filterlist-lambdax)                                           | Alias for `list_filter`.                                                                                                                                                                                                                                                                                                                   |
| [`list_apply(list, lambda(x))`](#list_transformlist-lambdax)                                    | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`list_filter(list, lambda(x))`](#list_filterlist-lambdax)                                      | Constructs a list from those elements of the input `list` for which the `lambda` function returns `true`. SereneDB must be able to cast the `lambda` function's return type to `BOOL`. The return type of `list_filter` is the same as the input list's. See [`list_filter` examples](../../sql/functions/lambda.md#list_filter-examples). |
| [`list_reduce(list, lambda(x, y)[, initial_value])`](#list_reducelist-lambdax-y-initial_value)  | Reduces all elements of the input `list` into a single scalar value by executing the `lambda` function on a running result and the next list element. The `lambda` function has an optional `initial_value` argument. See [`list_reduce` examples](../../sql/functions/lambda.md#list_reduce-examples).                                    |
| [`list_transform(list, lambda(x))`](#list_transformlist-lambdax)                                | Returns a list that is the result of applying the `lambda` function to each element of the input `list`. The return type is defined by the return type of the `lambda` function. See [`list_transform` examples](../../sql/functions/lambda.md#list_transform-examples).                                                                   |
| [`reduce(list, lambda(x, y)[, initial_value])`](#list_reducelist-lambdax-y-initial_value)       | Alias for `list_reduce`.                                                                                                                                                                                                                                                                                                                   |

<!-- markdownlint-enable MD056 -->

#### `list_filter(list, lambda(x))`

Constructs a list from those elements of the input `list` for which the `lambda` function returns `true`. SereneDB must be able to cast the `lambda` function's return type to `BOOL`. The return type of `list_filter` is the same as the input list's. See [`list_filter` examples](../../sql/functions/lambda.md#list_filter-examples). Aliases: `array_filter`, `filter`.

<SqlLogicTest id="sql/functions/lambda/list_filter" />

#### `list_reduce(list, lambda(x, y)[, initial_value])`

Reduces all elements of the input `list` into a single scalar value by executing the `lambda` function on a running result and the next list element. The `lambda` function has an optional `initial_value` argument. See [`list_reduce` examples](../../sql/functions/lambda.md#list_reduce-examples). Aliases: `array_reduce`, `reduce`.

<SqlLogicTest id="sql/functions/lambda/list_reduce" />

#### `list_transform(list, lambda(x))`

Returns a list that is the result of applying the `lambda` function to each element of the input `list`. The return type is defined by the return type of the `lambda` function. See [`list_transform` examples](../../sql/functions/lambda.md#list_transform-examples). Aliases: `apply`, `array_apply`, `array_transform`, `list_apply`.

<SqlLogicTest id="sql/functions/lambda/list_transform" />

<!-- markdownlint-enable MD001 -->

## Nesting Lambda Functions

All scalar functions can be arbitrarily nested. For example, nested lambda functions to get all squares of even list elements:

<SqlLogicTest id="sql/functions/lambda/example_001" />

Nested lambda function to add each element of the first list to the sum of the second list:

<SqlLogicTest id="sql/functions/lambda/example_002" />

## Scoping

Lambda functions conform to scoping rules in the following order:

-   inner lambda parameters
-   outer lambda parameters
-   column names
-   macro parameters

<SqlLogicTest id="sql/functions/lambda/scoping_table_column/example_003" />

## Indexes as Parameters

All lambda functions accept an optional extra parameter that represents the index of the current element.
This is always the last parameter of the lambda function (e.g., `i` in `(x, i)`), and is 1-based (i.e., the first element has index 1).

Get all elements that are larger than their index:

<SqlLogicTest id="sql/functions/lambda/example_004" />

## Examples

### `list_transform` Examples

Incrementing each list element by one:

<SqlLogicTest id="sql/functions/lambda/example_005" />

Transforming strings:

<SqlLogicTest id="sql/functions/lambda/example_006" />

Combining lambda functions with other functions:

<SqlLogicTest id="sql/functions/lambda/example_007" />

### `list_filter` Examples

Filter out negative values:

<SqlLogicTest id="sql/functions/lambda/example_008" />

Divisible by 2 and 5:

<SqlLogicTest id="sql/functions/lambda/example_009" />

In combination with `range(...)` to construct lists:

<SqlLogicTest id="sql/functions/lambda/example_010" />

### `list_reduce` Examples

Sum of all list elements:

<SqlLogicTest id="sql/functions/lambda/example_011" />

Only add up list elements if they are greater than 2:

<SqlLogicTest id="sql/functions/lambda/example_012" />

Concat all list elements:

<SqlLogicTest id="sql/functions/lambda/example_013" />

Concatenate elements with the index without an initial value:

<SqlLogicTest id="sql/functions/lambda/example_014" />

Concatenate elements with the index with an initial value:

<SqlLogicTest id="sql/functions/lambda/example_015" />

## Limitations

Subqueries in lambda expressions are not supported. For example:

<SqlLogicTest id="sql/functions/lambda/example_016" />
