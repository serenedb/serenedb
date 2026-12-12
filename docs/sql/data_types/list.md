---
title: "Lists in SQL: several values in one LIST column"
sidebar_label: List
description: "Store several values of one type in a LIST column, such as TEXT[]. Create lists, read elements by position, filter by element and turn lists into rows."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A `LIST` holds any number of values of one type, so a single column can store all tags of a product. Declare the column as the type of the values followed by brackets, such as `TEXT[]`, and write a list in brackets:

<SqlLogicTest id="sql/data_types/list/overview" />

Each row can have a list of another length, and a list can be empty. `LIST` is the counterpart of PostgreSQL's array types, and clients receive lists as PostgreSQL arrays, such as `{office,light}`.

- To test a value against a fixed list of constants, as in `name IN ('desk', 'lamp')`, see [IN](../../reference/sql/expressions/operators.md#in).
- If all lists of a column have the same length, as embeddings do, use the [`ARRAY` type](./array.md).
- The [data types overview](./index.md#nested--composite-types) compares lists with structs, maps and the other nested types.

## Create a list {#creating-lists}

Brackets and the function `list_value` create a list from constants, columns or other expressions. Elements can be `NULL`, and a list can contain lists:

<SqlLogicTest id="sql/data_types/list/create_lists" />

PostgreSQL's form `ARRAY[1, 2, 3]` works too, and a comma after the last element is allowed. All elements get one common type, so `[1, 2.5]` is a list of `DECIMAL` values. A value that doesn't convert to that type is an error:

<SqlLogicTest id="sql/data_types/list/element_type_error" />

The aggregate functions [`list`](../../reference/sql/functions/aggregates.md#listarg) and `array_agg` collect the values of a column into a list. They return `NULL` when there are no rows:

<SqlLogicTest id="sql/data_types/list/collect_rows" />

Text with a separator becomes a list with `string_to_array`. Text that already has the form of a list can be cast:

<SqlLogicTest id="sql/data_types/list/from_text" />

`array_to_string(tags, ',')` turns a list back into text with a separator. The cast `tags::TEXT` gives the form `[office, wood, sale]`.

### List columns of other types {#list-columns}

Lists work with every element type, such as `INTEGER[]`, `DATE[]`, and `INTEGER[][]` for lists of integer lists. A list of [structs](./struct.md) holds small records:

<SqlLogicTest id="sql/data_types/list/list_columns" />

The type of a list column always has brackets. The word `LIST` in a column definition is an error.

In `CREATE TABLE ... AS`, write an empty list with its type, such as `[]::TEXT[]`. A column made from a plain `[]` can hold only `NULL` elements.

## Read elements and slices {#retrieving-from-lists}

Positions start at 1, and negative positions count from the end. A position without an element gives `NULL`. A slice such as `[2:3]` is a list with both ends included, and it can be empty:

<SqlLogicTest id="sql/data_types/list/read_elements" />

For the tags of the desk, `['office', 'wood', 'sale']`:

| Expression | Result |
| --- | --- |
| `tags[3]`, `tags[-1]` | `sale` |
| `tags[1 + 1]` | `wood` |
| `tags[2:3]`, `tags[-2:]` | `{wood,sale}` |
| `tags[:2]` | `{office,wood}` |
| `tags[1:3:2]`, every second element | `{office,sale}` |

`list_extract(tags, 3)` is the function form of `tags[3]`, and `list_slice(tags, 2, 3)` that of `tags[2:3]`. `array_extract` and `array_slice` do the same. [Slicing](../functions/list.md#slicing) describes all forms.

`len` returns the number of elements. `array_length(tags, 1)` does too, but it returns `NULL` for an empty list.

## Filter rows by list element {#filter-by-element}

`value = ANY(tags)` is true when the list contains the value. The operator `@>` tests whether the list on its left contains all elements of the list on its right, and `&&` whether two lists share an element:

<SqlLogicTest id="sql/data_types/list/find_by_element" />

`'office' IN tags` and `list_contains(tags, 'office')` work like `= ANY`. They differ for a list with `NULL` elements, as [ANY, SOME and ALL](../../reference/sql/expressions/operators.md#any-some-and-all) shows. `NOT list_contains(tags, 'office')` finds the rows without the value.

An [inverted index](../statements/create_index/inverted.md) can index the elements of a `TEXT[]` column for search.

## Turn a list into rows {#unnest}

[`unnest`](../../reference/sql/select/unnest.md) returns a row for each element. Use it to group or join by element:

<SqlLogicTest id="sql/data_types/list/unnest" />

A product with an empty list has no rows in the result.

## Change a list {#change-a-list}

`UPDATE` replaces the list of a row. Build the replacement from the old list:

<SqlLogicTest id="sql/data_types/list/change_lists" />

`||` joins two lists, so put a single element in brackets or use `list_append(tags, 'new')`. Both treat a `NULL` list as empty.

An assignment to one element, such as `SET tags[1] = 'sale'`, is a syntax error. Write `SET tags = ['sale'] || tags[2:]` to replace the first element.

## Compare and sort lists {#comparison-and-ordering}

Lists work with all [comparison operators](../../reference/sql/expressions/operators.md#comparison-operators), for example in `WHERE` and `HAVING`. `ORDER BY`, `GROUP BY` and `DISTINCT` follow the same rules. All of these comparisons are true:

<SqlLogicTest id="sql/data_types/list/compare_lists" />

- Lists compare element by element, and the first difference decides.
- Without a difference, the shorter list is less. The empty list is less than all others.
- Two lists are equal when they have the same length and equal elements, so `[] < []` is false.
- A `NULL` element equals another `NULL` element and is greater than any other value, as in PostgreSQL.
- An inner list is one element, and it compares by the same rules.

The result is `NULL` only when one of the two lists is `NULL`.

## Differences from PostgreSQL arrays {#postgresql-arrays}

- The type `INTEGER[3]` is a fixed-length [`ARRAY`](./array.md). PostgreSQL ignores the number.
- `INTEGER[]` holds plain lists, and a list of lists needs `INTEGER[][]`. In PostgreSQL, both types hold arrays with any number of dimensions.
- Inner lists can have different lengths, which PostgreSQL doesn't allow.
- `tags[-1]` is the last element. In PostgreSQL, it is `NULL` for an array that starts at 1.
- The first position is always 1. Array text with other bounds, such as `[0:2]={1,2,3}`, is an error.

### Lists in clients {#clients}

PostgreSQL drivers read and send lists as arrays, so a Python list can be a query parameter for a `TEXT[]` column.

The binary result format of PostgreSQL has no form for inner lists of different lengths or for an inner list that is `NULL`. A client that uses the format gets an error such as `cannot represent a ragged array in the binary format; inner dimensions must all have the same length`. Cast such a value to `TEXT` or `JSON`:

<SqlLogicTest id="sql/data_types/list/uneven_lists" />

## List functions {#functions}

[List functions](../functions/list.md) sort, filter, transform and aggregate the elements of a list. Many of them also have PostgreSQL's names, such as `array_append`, `array_position` and `array_to_string`.

A [list comprehension](../functions/list.md#list-comprehension) applies an expression to each element: `[upper(tag) FOR tag IN tags]` gives the tags in upper case.
