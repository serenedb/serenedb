---
title: Struct
description: "Nest named fields in one STRUCT column. Build structs with struct_pack or {'key': value}, read fields with dot notation, and change fields with ALTER TABLE."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

Conceptually, a `STRUCT` column contains an ordered list of columns called “entries”. The entries are referenced by name using strings. This document refers to those entry names as keys. Each row in the `STRUCT` column must have the same keys. The names of the struct entries are part of the _schema_. Each row in a `STRUCT` column must have the same layout. The names of the struct entries are case-insensitive.

`STRUCT`s are typically used to nest multiple columns into a single column, and the nested column can be of any type, including other `STRUCT`s and `LIST`s.

`STRUCT`s are similar to PostgreSQL's `ROW` type. The key difference is that SereneDB `STRUCT`s require the same keys in each row of a `STRUCT` column. This allows SereneDB to provide significantly improved performance by fully utilizing its vectorized execution engine, and also enforces type consistency for improved correctness. SereneDB's `row` function returns a [`TUPLE`](./tuple.md), a struct without field names, which casts to a `STRUCT` field by field, and `ROW(a INTEGER, b VARCHAR)` as a type is another way to write `STRUCT(a INTEGER, b VARCHAR)`. See an example below and the [`STRUCT` functions documentation](../../reference/sql/functions/struct.md) for details.

See the [data types overview](../../sql/data_types/index.md) for a comparison between nested data types.

## Creating Structs

Structs can be created using the [`struct_pack(name := expr, ...)`](../../reference/sql/functions/struct.md) function, the equivalent array notation `{'name': expr, ...}`, using a row variable, or by casting the [tuple](./tuple.md) that the `row` function returns.

Create a struct using the `struct_pack` function. Note the lack of single quotes around the keys and the use of the `:=` operator:

<SqlLogicTest id="sql/data_types/struct/example_001" />

Create a struct using the array notation:

<SqlLogicTest id="sql/data_types/struct/example_002" />

Create a struct using a row variable:

<SqlLogicTest id="sql/data_types/struct/example_003" />

Create a struct of integers:

<SqlLogicTest id="sql/data_types/struct/example_004" />

Create a struct of strings with a `NULL` value:

<SqlLogicTest id="sql/data_types/struct/example_005" />

Create a struct with a different type for each key:

<SqlLogicTest id="sql/data_types/struct/example_006" />

Create a struct of structs with `NULL` values:

<SqlLogicTest id="sql/data_types/struct/example_007" />

## Adding or Updating Fields of Structs

To add new fields or update existing ones, you can use `struct_update`:

<SqlLogicTest id="sql/data_types/struct/example_008" />

Alternatively, `struct_insert` also allows adding new fields but not updating existing ones.

## Retrieving from Structs

Retrieving a value from a struct can be accomplished using dot notation, bracket notation, or through [struct functions](../../reference/sql/functions/struct.md) like `struct_extract`.

Use dot notation to retrieve the value at a key's location. In the following query, the subquery generates a struct column `a`, which we then query with `a.x`.

<SqlLogicTest id="sql/data_types/struct/example_009" />

If a key contains a space, simply wrap it in double quotes (`"`).

<SqlLogicTest id="sql/data_types/struct/example_010" />

Bracket notation may also be used. Note that this uses single quotes (`'`) since the goal is to specify a certain string key and only constant expressions may be used inside the brackets (no expressions):

<SqlLogicTest id="sql/data_types/struct/example_011" />

The `struct_extract` function is also equivalent. This returns 1:

<SqlLogicTest id="sql/data_types/struct/example_012" />

### `unnest` / `STRUCT.*`

Rather than retrieving a single key from a struct, the `unnest` special function can be used to retrieve all keys from a struct as separate columns.
This is particularly useful when a prior operation creates a struct of unknown shape, or if a query must handle any potential struct keys:

<SqlLogicTest id="sql/data_types/struct/example_013" />

The same can be achieved with the star notation (`*`), which additionally allows [modifications of the returned columns](../../reference/sql/expressions/star.md):

<SqlLogicTest id="sql/data_types/struct/example_014" />

<DocCallout type="attention">
The star notation is currently limited to top-level struct columns and non-aggregate expressions.
</DocCallout>

## Dot Notation Order of Operations

Referring to structs with dot notation can be ambiguous with referring to schemas and tables. In general, SereneDB looks for columns first, then for struct keys within columns. SereneDB resolves references in these orders, using the first match to occur:

### No Dots

<SqlLogicTest id="sql/data_types/struct/example_015" />

1. `part1` is a column

### One Dot

<SqlLogicTest id="sql/data_types/struct/example_016" />

1. `part1` is a table, `part2` is a column
2. `part1` is a column, `part2` is a property of that column

### Two (or More) Dots

<SqlLogicTest id="sql/data_types/struct/example_017" />

1. `part1` is a schema, `part2` is a table, `part3` is a column
2. `part1` is a table, `part2` is a column, `part3` is a property of that column
3. `part1` is a column, `part2` is a property of that column, `part3` is a property of that column

Any extra parts (e.g., `.part4.part5`, etc.) are always treated as properties

## Creating Structs with the `row` Function

The `row` function returns a [`TUPLE`](./tuple.md): a struct whose fields have no names.
A tuple casts to a struct with the same number of fields, field by field in order, so `row` can fill a struct column.
For example, inserting values into a struct column using the `row` function:

<SqlLogicTest id="sql/data_types/struct/example_018" />

The table will contain a single entry:

<SqlLogicTest id="sql/data_types/struct/example_019" />

The following produces the same result as above:

<SqlLogicTest id="sql/data_types/struct/example_020" />

Initializing a column with the `row` function creates a `TUPLE` column:

<SqlLogicTest id="sql/data_types/struct/example_021" />

When casting between structs that have field names, the names of at least one field have to match. Therefore, the following query will fail:

<SqlLogicTest id="sql/data_types/struct/example_022" />

A workaround for this is to use [`struct_pack`](#creating-structs) instead:

<SqlLogicTest id="sql/data_types/struct/example_023" />

The `row` function can combine values of different types. For example:

<SqlLogicTest id="sql/data_types/struct/example_024" />

With two or more values, `row` can be left out. The following query returns the same result as the previous one:

<SqlLogicTest id="sql/data_types/struct/example_025" />

## Comparison and Ordering

The `STRUCT` type can be compared using all the [comparison operators](../../reference/sql/expressions/operators.md#comparison-operators). These comparisons can be used in [logical expressions](../../reference/sql/expressions/operators.md#and-or-and-not) such as `WHERE` and `HAVING` clauses and return [`BOOLEAN` values](../../reference/sql/types/boolean.md).

Comparisons are done in lexicographical order, with individual entries being compared as usual except that `NULL` values are treated as larger than all other values.

Specifically:

-   If all values of `s1` and `s2` compare equal, then `s1` and `s2` compare equal.
-   else, if `s1.value[i] < s2.value[i] OR s2.value[i] is NULL` for the first index `i` where `s1.value[i] != s2.value[i]`, then `s1` is less than `s2`, and vice versa.

Structs of different types are implicitly cast to a struct type with the union of the involved keys, following the rules for [combination casting](../../reference/sql/expressions/casting.md#structs).

The following queries return `true`:

<SqlLogicTest id="sql/data_types/struct/example_026" />

<SqlLogicTest id="sql/data_types/struct/example_027" />

<SqlLogicTest id="sql/data_types/struct/example_028" />

<SqlLogicTest id="sql/data_types/struct/example_029" />

<SqlLogicTest id="sql/data_types/struct/example_030" />

<SqlLogicTest id="sql/data_types/struct/example_031" />

<SqlLogicTest id="sql/data_types/struct/example_033" />

<SqlLogicTest id="sql/data_types/struct/example_035" />

The following queries return `false`:

<SqlLogicTest id="sql/data_types/struct/example_032" />

<SqlLogicTest id="sql/data_types/struct/example_034" />

<SqlLogicTest id="sql/data_types/struct/example_036" />

## Updating the Schema

With SereneDB it's possible to update the sub-schema of structs using the [`ALTER TABLE` clause](../../reference/sql/statements/alter-table.md). Adding, dropping or renaming a struct field rewrites the stored values of the column; added fields are backfilled with `NULL`. Nested structs are addressed with a dotted path (`s.sub.field`).

To follow the examples, initialize the `test` table as follows:

<SqlLogicTest id="sql/data_types/struct/example_037" />

### Adding a Field

Add field `k INTEGER` to struct `s` in table `test`:

<SqlLogicTest id="sql/data_types/struct/example_038" />

### Dropping a Field

Drop field `i` from struct `s` in table `test`:

<SqlLogicTest id="sql/data_types/struct/example_039" />

### Renaming a Field

Rename field `j` of struct `s` to `v1` in table `test`:

<SqlLogicTest id="sql/data_types/struct/example_040" />

## Functions

See [Struct Functions](../../reference/sql/functions/struct.md).
