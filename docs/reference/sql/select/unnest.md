---
redirect_from:
    - /docs/sql/query_syntax/unnest
title: "SQL unnest function: turn an array into rows"
sidebar_label: Unnesting
description: "unnest turns an array into rows: an array literal, or an array column with CROSS JOIN UNNEST. Number elements, unnest arrays side by side, unpack structs."
sidebar_position: 6
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`unnest` turns an array into one row per element. Unnest an array literal:

<SqlLogicTest id="reference/sql/select/unnest/array_to_rows" />

For an array column, join the table with `unnest` in `FROM`. Many examples on this page use this table:

<SqlLogicTest id="reference/sql/select/unnest/orders" />

`CROSS JOIN unnest(products)` joins each order with the elements of its own array. A comma, `JOIN ... ON true` and the [other spellings](#unnest-a-column-in-from) return the same rows:

<SqlLogicTest id="reference/sql/select/unnest/from_table" />

Cleo's order has no products, so it isn't in the result. A [`LEFT JOIN`](#keep-rows-with-an-empty-array) keeps it.

The argument can be an array, a [list](../types/arrays-and-lists.md) or a [fixed-size array](../types/arrays-and-lists.md) with elements of any type. A multirange gives one row for each of its ranges. To change an array without turning it into rows, use the [list and array functions](../functions/lists-and-arrays.md).

<a id="lateral-unnest-join-a-table-with-its-arrays"></a>

## Unnest a column in FROM

In `FROM`, `unnest` can read the columns of the tables before it. This is a [lateral join](./joins.md#lateral-joins):

<SqlLogicTest id="reference/sql/select/unnest/lateral" />

`AS p(product, quantity)` names the result `p` and its columns `product` and `quantity`. For a single array, `AS product` is enough to name the column.

Every join that can read the table before it works with `unnest`, and the keyword `LATERAL` is optional in each of them. These are all the spellings, and what each does with Cleo's empty array:

| Spelling | A row with an empty or `NULL` array |
| --- | --- |
| `FROM orders CROSS JOIN [LATERAL] unnest(products) AS product` | left out |
| `FROM orders, [LATERAL] unnest(products) AS product` | left out |
| `FROM orders [INNER] JOIN [LATERAL] unnest(products) AS product ON true` | left out |
| `FROM orders LEFT [OUTER] JOIN [LATERAL] unnest(products) AS product ON true` | kept, with `NULL` for `product` |
| `SELECT id, unnest(products) AS product FROM orders`, in the [select list](#unnest-in-the-select-list) | left out |

`JOIN` and `LEFT JOIN` need an `ON` clause. A condition other than `true` keeps only the elements that meet it, such as `ON product <> 'pen'`. `RIGHT JOIN` and `FULL JOIN` with `unnest` are an error, because `unnest` reads a column of the table on the left.

### Keep rows with an empty array

An empty array and a `NULL` array give no rows. A `NULL` element gives a row:

<SqlLogicTest id="reference/sql/select/unnest/empty_arrays" />

In a join with `unnest`, a table row with an empty array disappears. `LEFT JOIN LATERAL` with the condition `true` keeps it:

<SqlLogicTest id="reference/sql/select/unnest/left_join" />

## Number the elements with WITH ORDINALITY {#keeping-track-of-list-entry-positions}

Rows have no fixed order without `ORDER BY`. `WITH ORDINALITY` adds a `BIGINT` column with the position of each element in its array, starting at 1:

<SqlLogicTest id="reference/sql/select/unnest/with_ordinality" />

Without a name of its own, this column is called `ordinality`.

In the select list, [`generate_subscripts`](../functions/lists-and-arrays.md#generate_subscriptsarr-dim) returns the positions:

<SqlLogicTest id="reference/sql/select/unnest/generate_subscripts" />

`row_number()` in the same select list numbers the rows of the table, so all elements of one array get the same number.

<a id="unnest-several-arrays-at-once"></a>

## Unnest several arrays side by side

With several arrays, `unnest` returns a column for each of them. The first elements make the first row, the second elements make the second row:

<SqlLogicTest id="reference/sql/select/unnest/several_arrays" />

A shorter array is filled up with `NULL`:

<SqlLogicTest id="reference/sql/select/unnest/different_lengths" />

Several calls in one select list, such as `SELECT unnest(products), unnest(quantities)`, go side by side in the same way.

Several calls in `FROM` return every combination of the elements:

<SqlLogicTest id="reference/sql/select/unnest/combinations" />

<a id="examples"></a>

<a id="unnesting-lists"></a>

## unnest in the select list

`unnest` also works in the select list. The other columns are repeated for each element, and an expression can use the element:

<SqlLogicTest id="reference/sql/select/unnest/select_list" />

In `WHERE`, in `VALUES` and inside an aggregate function, `unnest` is an error:

<SqlLogicTest id="reference/sql/select/unnest/not_supported_error" />

Move it to `FROM`. The element is then a column that every part of the query can use:

<SqlLogicTest id="reference/sql/select/unnest/filter_and_group" />

To find the orders with a certain product, test the array with [`ANY`](../expressions/operators.md#any-some-and-all): `WHERE 'pen' = ANY(products)`.

## Insert many rows from arrays

With one array parameter for each column, an application inserts any number of rows with a single [prepared statement](../prepared-statements.md):

<SqlLogicTest id="reference/sql/select/unnest/insert_rows" />

## Turn text, JSON or a map into rows

`string_to_array` splits text into an array:

<SqlLogicTest id="reference/sql/select/unnest/split_text" />

Text in the form of an array needs a cast, such as `'{pen,lamp}'::TEXT[]`. Without it, `unnest` fails:

<SqlLogicTest id="reference/sql/select/unnest/text_error" />

Other values need a function that fits their type:

- [`regexp_split_to_table`](../functions/pattern-matching.md#regexp_split_to_tablestring-regex-options) splits text at a regular expression.
- [`json_array_elements`](../functions/json.md#json-set-returning-functions) returns the elements of a JSON array.
- `unnest(map_entries(m), recursive := true)` returns the keys and values of the [map](../types/map.md) `m`.

## Unnest structs into columns {#unnesting-structs}

`unnest` turns a [struct](../types/struct-and-row.md) into columns, one for each field. A struct inside it stays a single column:

<SqlLogicTest id="reference/sql/select/unnest/struct" />

This works in the select list, with `unnest` on its own. An expression such as `unnest(size) + 1` is an error for a struct.

For a list of structs, unnest the list in `FROM` and read the fields with a dot:

<SqlLogicTest id="reference/sql/select/unnest/list_of_structs" />

In the select list, `recursive := true` makes both the rows and a column for each field:

<SqlLogicTest id="reference/sql/select/unnest/all_fields" />

These columns can't be used by name in `WHERE` or `ORDER BY` of the same query. The example sorts them by position. The form with `FROM` has no such limit, and `AS l(line)` with `line.*` returns all fields there.

For an array of a [composite type](../statements/create-type.md), `unnest` in `FROM` returns a column for each field, and the alias stands for the whole value:

<SqlLogicTest id="reference/sql/select/unnest/composite_type" />

## Unnest nested lists {#recursive-unnest}

`unnest` opens one level of a nested list:

<SqlLogicTest id="reference/sql/select/unnest/nested_lists" />

`recursive := true` opens all levels:

<SqlLogicTest id="reference/sql/select/unnest/recursive" />

It opens the lists first and then the structs, with the structs inside them. A list inside a struct stays a list:

<SqlLogicTest id="reference/sql/select/unnest/recursive_struct" />

### Options of unnest

| Option | Default | Effect |
| --- | --- | --- |
| `recursive` | `false` | Opens all levels of nested lists and structs |
| `max_depth` | `1`, or all levels with `recursive := true` | Opens this number of levels. The smallest value is 1. |
| `keep_parent_names` | `false` | Names each column after the path to its field, such as `size.width` |

The value of an option is a constant, and `NULL` is an error.

The options work in the select list. In `FROM`, call `unnest` in a subquery to use them:

<SqlLogicTest id="reference/sql/select/unnest/recursive_in_from" />

### Limit the depth with max_depth {#setting-the-maximum-depth-of-unnesting}

This list has three levels, and `max_depth := 2` opens two of them. It works without `recursive := true`:

<SqlLogicTest id="reference/sql/select/unnest/max_depth" />

With `max_depth := 3`, the result is the five numbers.

### Keep the names of parent fields {#keep-column-names-when-recursively-unnesting}

With `recursive := true`, a column has the name of its own field, such as `width`. Fields with the same name in two structs give two columns with the same name. `keep_parent_names := true` tells them apart:

<SqlLogicTest id="reference/sql/select/unnest/keep_parent_names" />

Combine it with `max_depth` to open only some of the levels.

## Turn rows back into an array

[`array_agg`](../functions/aggregates.md#listarg) collects the elements in an array again:

<SqlLogicTest id="reference/sql/select/unnest/back_to_array" />

To change or sort the elements of an array, a [list function](../functions/lists-and-arrays.md) such as `list_transform` or `list_sort` is enough.

## Differences from PostgreSQL

- For a nested array such as `ARRAY[[1, 2], [3, 4]]`, PostgreSQL returns the four numbers. SereneDB returns the two inner arrays. `recursive := true` returns the numbers.
- An array of structs without a type of their own, such as `[{'a': 1}]`, gives one column with the whole value in `FROM`. PostgreSQL refuses such an array without a list of column definitions.
- The columns of `unnest` with several arrays are named `unnest1`, `unnest2` and so on. In PostgreSQL, each of them is named `unnest`.
- `unnest` with several arrays also works in the select list. PostgreSQL allows it only in `FROM`.
- PostgreSQL accepts `INSERT INTO ... VALUES (unnest(...))`. In SereneDB it is an error. Use `INSERT INTO ... SELECT unnest(...)`.
- PostgreSQL's `ROWS FROM (...)` is a syntax error. Pass several arrays to one `unnest`.
- PostgreSQL has no `STRUCT` type and none of the options `recursive`, `max_depth` and `keep_parent_names`.
