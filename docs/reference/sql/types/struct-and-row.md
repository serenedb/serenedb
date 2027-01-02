---
redirect_from:
    - /docs/sql/data_types/struct
    - /docs/sql/data_types/tuple
title: Struct and row types
description: "Group named fields in a STRUCT column or unnamed ones in a TUPLE, build them with {...} and row(), read fields, compare values and change struct fields."
sidebar_position: 7
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

A `STRUCT` and a `TUPLE` both hold a fixed set of fields in one value, and each field can have a type of its own. A `STRUCT` names its fields, and a `TUPLE` reaches them by position. The function `row` returns a tuple, which casts to a struct field by field.

The [data types overview](./index.md#nested--composite-types) compares both with lists, maps and the other nested types.

## Structs {#structs}

A `STRUCT` value is a set of named fields in a fixed order. This page calls the field names keys. The keys and their types belong to the type of the column, so every row of a `STRUCT` column has the same keys, in the same order, with the same types. Keys follow the [rules for names](../identifiers-and-keywords.md#case-sensitivity-of-keys-in-nested-data-structures): without quotes they fold to lowercase.

A struct groups several columns into one. A field can be of any type, including another `STRUCT` or a `LIST`.

`STRUCT`s are like PostgreSQL's row types, and a PostgreSQL row type is a `STRUCT` in SereneDB: after `CREATE TYPE planet AS (name TEXT, moons INTEGER)`, the type of `ROW('mars', 2)::planet` is `STRUCT(name VARCHAR, moons INTEGER)`. The difference is that every row of a `STRUCT` column has the same keys. That makes queries on struct columns fast, and it keeps each key's values of one type. A query reads only the keys it uses. When it returns whole structs, but filters, joins or sorts by one key, it reads the other keys only for the rows it returns.

`ROW(a INTEGER, b VARCHAR)` as a type is another way to write `STRUCT(a INTEGER, b VARCHAR)`. The function `row(...)` returns a [`TUPLE`](#tuples), a struct without field names, which can fill a struct column. [Struct functions](../functions/struct.md) lists the functions for structs.

### Creating Structs

There are four ways to build a struct:

- the function [`struct_pack(name := expr, ...)`](../functions/struct.md)
- braces, `{'name': expr, ...}`
- the name of a table or subquery, which gives a struct of its row
- a cast of a [tuple](#tuples), such as the result of `row(...)`

`struct_pack` takes the keys without quotes and uses `:=`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_001" />

Braces take the keys as strings:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_002" />

The name of a subquery stands for its whole row, and inside of an expression `name.*` does too:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_003" />

The whole row of a table is a record. `orders::orders` casts it to the row type of the table, for a function or an `unnest` that needs this type. Where an outer join finds no match, the whole row is `NULL`, not a struct of `NULL`s.

A struct can hold values of one type:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_004" />

A field can be `NULL`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_005" />

Each key can have a type of its own:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_006" />

A struct can hold structs, and a nested struct can be `NULL`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_007" />

### Adding or Updating Fields of Structs

`struct_update` adds keys and replaces the values of keys that exist:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_008" />

`struct_insert` only adds keys. A key that the struct already has is an error.

### Retrieving from Structs

Read a field with a dot, with brackets or with a [struct function](../functions/struct.md) such as `struct_extract`. A query on a table or a Parquet file reads only the fields it uses, not the whole struct.

After a dot, write the key. Here the subquery returns a struct column `a`, and `a.x` reads its key `x`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_009" />

Put a key with a space in double quotes:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_010" />

Brackets take the key as a string in single quotes. The key must be a constant:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_011" />

`struct_extract` returns the same value:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_012" />

#### `unnest` / `STRUCT.*`

`unnest` turns every key of a struct into a column of its own. This helps when a query doesn't know the keys in advance:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_013" />

The star `*` does the same and takes the [modifiers of the star expression](../expressions/star.md), such as `EXCLUDE`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_014" />

<DocCallout type="attention">
The star works on a struct column, in the outer query and in subqueries alike. It doesn't reach into a struct nested in another struct: for a struct column `n` with a struct field `b`, `n.b.*` fails with `Did not expect more than one column in front of a star expression`. It must also stand on its own in the select list: for a struct column `a`, `max(a.*)` fails with `STAR expression is only allowed as the root element of an expression`.
</DocCallout>

### Dot Notation Order of Operations

A name with dots can point at a schema, a table, a column or a key in a struct. SereneDB tries the readings in the order below and takes the first one that matches, so columns win over struct keys.

#### No Dots

<SqlLogicTest id="reference/sql/types/struct-and-row/example_015" />

1. `part1` is a column

#### One Dot

<SqlLogicTest id="reference/sql/types/struct-and-row/example_016" />

1. `part1` is a table, `part2` is a column
2. `part1` is a column, `part2` is a key of that column

#### Two (or More) Dots

<SqlLogicTest id="reference/sql/types/struct-and-row/example_017" />

1. `part1` is a schema, `part2` is a table, `part3` is a column
2. `part1` is a table, `part2` is a column, `part3` is a key of that column
3. `part1` is a column, `part2` is a key of that column, `part3` is a key of `part2`

Every part after the third, such as `.part4.part5`, is a key.

### Creating Structs with the `row` Function

`row` returns a [`TUPLE`](#tuples), whose fields have no names. A tuple casts to a struct with as many fields, in order, so `row` can fill a struct column:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_018" />

The table has one row:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_019" />

An explicit cast gives the same result:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_020" />

A column created from `row` without a cast is a `TUPLE` column:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_021" />

A cast between two structs with keys needs at least one key that both have. This cast fails:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_022" />

Build the target struct with [`struct_pack`](#creating-structs) instead:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_023" />

`row` takes values of different types:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_024" />

With two or more values, the word `row` can be left out. This query returns the same as the one above:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_025" />

### Updating the Schema

[`ALTER TABLE`](../statements/alter-table.md) adds, drops and renames the fields of a struct column. Each change rewrites the stored values of the column, and an added field is `NULL` in every row. A dotted path such as `s.sub.field` names a field of a nested struct. Another field is another type of the column, so this fails while a [view uses the column](../statements/create-view.md#change-the-tables-behind-a-view).

The examples use this table:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_037" />

#### Adding a Field

Add the field `k INTEGER` to the struct `s`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_038" />

#### Dropping a Field

Drop the field `i` of the struct `s`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_039" />

#### Renaming a Field

Rename the field `j` of the struct `s` to `v1`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_040" />

## Tuples {#tuples}

| Name | Description |
| :--- | :--- |
| `TUPLE` | Fixed sequence of values without field names |

A `TUPLE` is a [`STRUCT`](#structs) whose fields have no names: each field is addressed by its position, starting at 1, and can have its own type. `TUPLE(INTEGER, VARCHAR)` holds an `INTEGER` and a `VARCHAR`. It works as an anonymous record.

### Creating Tuples

The `row` function returns a tuple of its arguments, and so does a parenthesized list of two or more values:

<SqlLogicTest id="reference/sql/types/struct-and-row/tuple_example_001" />

### Tuple Columns

Declare a column as `TUPLE(type, ...)` and fill it with `row(...)`. A field of a tuple can be `NULL` while the tuple itself is not:

<SqlLogicTest id="reference/sql/types/struct-and-row/tuple_example_002" />

[`CREATE TYPE`](../statements/create-type.md) gives a tuple type a name:

<SqlLogicTest id="reference/sql/types/struct-and-row/tuple_example_003" />

### Accessing Fields

`t[i]` returns the field at position `i`, counting from 1, and is the same as `struct_extract(t, i)`. The position must be a constant, and a position outside the tuple is an error. A tuple has no field names, so dot notation and the struct functions that work with names, such as `struct_insert` and `struct_update`, don't apply to it.

<SqlLogicTest id="reference/sql/types/struct-and-row/tuple_example_004" />

### Casting

A tuple casts to a `STRUCT` with the same number of fields, and a `STRUCT` casts to a tuple, field by field in order: the names play no part. This is how `row(...)` fills a struct column, see [Creating Structs with the `row` Function](#creating-structs-with-the-row-function). A cast between different numbers of fields fails.

<SqlLogicTest id="reference/sql/types/struct-and-row/tuple_example_005" />

<a id="postgresql-clients"></a>

### Tuples in clients

Clients receive a tuple as the wire protocol's `record` type, in the text form of a record: `(1,a)`, with a `NULL` field left empty. A cast to `VARCHAR` writes `(1, a)` instead. A tuple type made with `CREATE TYPE` reaches clients as that type: it is a composite type in `pg_type`, and `pg_attribute` names its fields `element1`, `element2` and so on.

<SqlLogicTest id="reference/sql/types/struct-and-row/tuple_example_006" />

## Comparison and Ordering

Structs and tuples work with all [comparison operators](../expressions/operators.md#comparison-operators). The comparisons fit in [logical expressions](../expressions/operators.md#and-or-and-not), for example in `WHERE` and `HAVING`, and return [`BOOLEAN` values](./boolean.md).

Two values compare field by field, in order. Fields compare as usual, except that `NULL` is greater than every other value:

- When all fields of `s1` and `s2` are equal, `s1` equals `s2`.
- Otherwise, take the first position `i` where the fields differ. If `s1.value[i] < s2.value[i]`, or `s2.value[i]` is `NULL`, then `s1` is less than `s2`, and the other way round.

Tuples compare the same way, position by position. A comparison of two `row(...)` or `(...)` expressions written in the query is different: a `NULL` field makes the result `NULL`, unless an earlier field already decides it:

<SqlLogicTest id="reference/sql/types/struct-and-row/tuple_compare" />

Two structs with different keys are first cast to one struct type that has the keys of both, by the rules for [combining struct types](../expressions/casting.md#structs).

These queries return `true`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_026" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_027" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_028" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_029" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_030" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_031" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_033" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_035" />

These queries return `false`:

<SqlLogicTest id="reference/sql/types/struct-and-row/example_032" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_034" />

<SqlLogicTest id="reference/sql/types/struct-and-row/example_036" />

## Functions

See [Struct functions](../functions/struct.md).
