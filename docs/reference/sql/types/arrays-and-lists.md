---
redirect_from:
    - /docs/sql/data_types/array
    - /docs/sql/data_types/list
title: Arrays and lists
description: "Store several values of one type in a LIST column such as TEXT[], or a fixed number of them in an ARRAY column such as FLOAT[3] for embeddings."
sidebar_position: 6
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A `LIST` and an `ARRAY` both hold several values of one type in a single field, in order. They differ in length:

- A `LIST`, declared as `TEXT[]`, can have a different number of elements in each row, such as the tags of a product.
- An `ARRAY`, declared with a length such as `FLOAT[3]`, has exactly that many elements in every row, such as an embedding.

The [data types overview](./index.md#nested--composite-types) compares both with structs, maps and the other nested types.

## Lists {#lists}

A `LIST` holds any number of values of one type, so a single column can store all tags of a product. Declare the column as the type of the values followed by brackets, such as `TEXT[]`, and write a list in brackets:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/overview" />

Each row can have a list of another length, and a list can be empty. Clients receive lists as arrays of the wire protocol, such as `{office,light}`.

- To test a value against a fixed list of constants, as in `name IN ('desk', 'lamp')`, see [IN](../expressions/operators.md#in).
- If all lists of a column have the same length, as embeddings do, use the [`ARRAY` type](#arrays).

### Create a list {#creating-lists}

Brackets and the function `list_value` create a list from constants, columns or other expressions. Elements can be `NULL`, and a list can contain lists:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/create_lists" />

The form `ARRAY[1, 2, 3]` works too, and a comma after the last element is allowed. All elements get one common type, so `[1, 2.5]` is a list of `DECIMAL` values. A value that doesn't convert to that type is an error:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/element_type_error" />

The aggregate functions [`list`](../functions/aggregates.md#listarg) and `array_agg` collect the values of a column into a list. They return `NULL` when there are no rows:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/collect_rows" />

Text with a separator becomes a list with `string_to_array`. Text that already has the form of a list can be cast:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/from_text" />

`array_to_string(tags, ',')` turns a list back into text with a separator. The cast `tags::TEXT` gives the form `[office, wood, sale]`.

#### List columns of other types {#list-columns}

Lists work with every element type, such as `INTEGER[]`, `DATE[]`, and `INTEGER[][]` for lists of integer lists. A list of [structs](./struct-and-row.md#structs) holds small records:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/list_columns" />

The type of a list column always has brackets. The word `LIST` in a column definition is an error.

In `CREATE TABLE ... AS`, write an empty list with its type, such as `[]::TEXT[]`. A column made from a plain `[]` can hold only `NULL` elements.

### Read elements and slices {#retrieving-from-lists}

Positions start at 1, and negative positions count from the end. A position without an element gives `NULL`. A slice such as `[2:3]` is a list with both ends included, and it can be empty:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/read_elements" />

For the tags of the desk, `['office', 'wood', 'sale']`:

| Expression | Result |
| --- | --- |
| `tags[3]`, `tags[-1]` | `sale` |
| `tags[1 + 1]` | `wood` |
| `tags[2:3]`, `tags[-2:]` | `{wood,sale}` |
| `tags[:2]` | `{office,wood}` |
| `tags[1:3:2]`, every second element | `{office,sale}` |

`list_extract(tags, 3)` is the function form of `tags[3]`, and `list_slice(tags, 2, 3)` that of `tags[2:3]`. `array_extract` and `array_slice` do the same. [Slicing](../functions/lists-and-arrays.md#slicing) describes all forms.

`len` returns the number of elements. `array_length(tags, 1)` does too, but it returns `NULL` for an empty list.

### Filter rows by list element {#filter-by-element}

`value = ANY(tags)` is true when the list contains the value. The operator `@>` tests whether the list on its left contains all elements of the list on its right, and `&&` whether two lists share an element:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/find_by_element" />

`'office' IN tags` and `list_contains(tags, 'office')` work like `= ANY`. They differ for a list with `NULL` elements, as [ANY, SOME and ALL](../expressions/operators.md#any-some-and-all) shows. `NOT list_contains(tags, 'office')` finds the rows without the value.

An [inverted index](../statements/create-index.md) can index the elements of a `TEXT[]` column for search.

### Turn a list into rows {#unnest}

[`unnest`](../select/unnest.md) returns a row for each element. Use it to group or join by element:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/unnest" />

A product with an empty list has no rows in the result.

### Change a list {#change-a-list}

`UPDATE` replaces the list of a row. Build the replacement from the old list:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/change_lists" />

`||` joins two lists, and also a list and an element of its type, such as `tags || 'new'::TEXT`. The type is needed there: like PostgreSQL, SereneDB reads a quoted constant beside a list as a list, so `tags || '{new,red}'` adds two elements and `tags || 'new'` fails. `list_append(tags, 'new')` always adds one element, and reads the constant as the type of the elements: `list_append(sizes, '42')` adds a number to a list of integers. All of them treat a `NULL` list as empty.

Beside a list of lists, `||` adds a list as one row: `[[1, 2]] || [3, 4]` and `[[1, 2]] || '{3,4}'` both give `{{1,2},{3,4}}`. A `NULL` or empty list adds no row, while a `NULL` element is added as an element.

An assignment to one element, such as `SET tags[1] = 'sale'`, is a syntax error. Write `SET tags = ['sale'] || tags[2:]` to replace the first element.

### Compare and sort lists {#comparison-and-ordering}

Lists work with all [comparison operators](../expressions/operators.md#comparison-operators), for example in `WHERE` and `HAVING`. `ORDER BY`, `GROUP BY` and `DISTINCT` follow the same rules. All of these comparisons are true:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/compare_lists" />

- Lists compare element by element, and the first difference decides.
- Without a difference, the shorter list is less. The empty list is less than all others.
- Two lists are equal when they have the same length and equal elements, so `[] < []` is false.
- A `NULL` element equals another `NULL` element and is greater than any other value, as in PostgreSQL.
- An inner list is one element, and it compares by the same rules.

The result is `NULL` only when one of the two lists is `NULL`.

### Dimensions and bounds {#postgresql-arrays}

- The type `INTEGER[3]` is a fixed-length [`ARRAY`](#arrays) with three elements.
- `INTEGER[]` holds plain lists, and a list of lists needs `INTEGER[][]`. Casting the text `'{{1,2},{3,4}}'` to `INTEGER[]` is an error.
- Inner lists can have different lengths.
- `tags[-1]` is the last element.
- The first position is always 1. Array text with other bounds, such as `[0:2]={1,2,3}`, is an error.

### Lists in clients {#clients}

Drivers read and send lists as arrays, so a Python list can be a query parameter for a `TEXT[]` column.

The binary result format of the wire protocol has no form for inner lists of different lengths or for an inner list that is `NULL`. A client that uses the format gets an error such as `cannot represent a ragged array in the binary format; inner dimensions must all have the same length`. Cast such a value to `TEXT` or `JSON`:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/uneven_lists" />

## Arrays {#arrays}

An `ARRAY` column holds the same number of elements of the same type in every row. The elements are often numbers, but they can be of any type, including `ARRAY`, `LIST` and `STRUCT`. A typical use is a column of vectors, such as [word embeddings](https://en.wikipedia.org/wiki/Word_embedding) or image embeddings. An `ARRAY` always has a fixed length; for a different number of elements in each row, use a [`LIST`](#lists).

### Create arrays {#creating-arrays}

The function [`array_value(expr, ...)`](../functions/lists-and-arrays.md#array_valuearg-) builds an array from its arguments:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_001" />

An array casts to a list on its own, so list functions and `[i]` work on it:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_002" />

A list casts to an array when it has the length of the array:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_003" />

When you cast a list slice to an array, only the elements in the slice must convert to the target type. A `NULL` element counts toward the length and stays `NULL`.

An array can hold arrays:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_004" />

An array can hold structs:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_005" />

### Declare an array column {#defining-an-array-field}

Write the element type and the length in brackets, `⟨TYPE_NAME⟩[⟨LENGTH⟩]`. This table has a column of three integers:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_006" />

### Read array elements {#retrieving-values-from-arrays}

Brackets, slices and [list functions](../functions/lists-and-arrays.md) such as `list_extract` and `array_extract` read the elements of an array. The examples use the table from [Declare an array column](#defining-an-array-field).

These three queries all return the first element:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_007" />

A slice returns a `LIST`:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_008" />

### Compare and sort arrays {#ordering}

Arrays compare element by element, and the first difference decides. A `NULL` element is greater than any other value, and two `NULL` elements are equal.

### Vector examples {#examples}

A table of image embeddings with three dimensions:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_009" />

The cross product of two vectors with three elements:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_010" />

The cosine similarity of each embedding to a query vector, most similar first:

<SqlLogicTest id="reference/sql/types/arrays-and-lists/example_011" />

<a id="see-also"></a>

## Functions {#functions}

[List functions](../functions/lists-and-arrays.md) sort, filter, transform and aggregate the elements of a list, and they all work on arrays too. Many of them have a second name that starts with `array_`, such as `array_append`, `array_position` and `array_to_string`.

A [list comprehension](../functions/lists-and-arrays.md#list-comprehension) applies an expression to each element: `[upper(tag) FOR tag IN tags]` gives the tags in upper case.

Arrays have functions of their own as well, such as `array_cross_product` and `array_cosine_similarity`: see [`ARRAY` functions](../functions/lists-and-arrays.md#array-native-functions).
