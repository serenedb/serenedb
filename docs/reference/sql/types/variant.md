---
redirect_from:
    - /docs/sql/data_types/variant
title: "VARIANT type: values of mixed types"
sidebar_label: Variant
description: "Store values of mixed types in one VARIANT column. Check each value's type with variant_typeof, extract nested fields and read or write it in Parquet."
split: headings
sidebar_position: 10
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `VARIANT` type stores typed, binary data where each row is self-contained with its own type information. This differs from the [JSON type](./json.md), which is physically stored as text. The same documents take less space as `VARIANT`: a million small objects took 31 MB as `VARIANT` and 52 MB as `JSON`.

A query reads only the fields that it asks for, so fields come faster from `VARIANT` than from `JSON`: in a scan of the whole table, in a filter, and for the rows that an [inverted index](../../../search/json.md) finds. From a table on an [object store](../../../operate/storage.md#caching) it downloads only these fields. With 200,000 log entries, a filter on one field or the sums of three fields took a tenth of the time. A query that returns whole documents, but filters, joins or sorts by a field, reads the rest of a document only for the rows it returns. Whole documents are faster from `JSON`: the server took about three times as long to return them as text from `VARIANT`.

Parquet files can hold [`VARIANT` columns](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md), a type the format added in 2025, and SereneDB [reads and writes them](#parquet-support).

## Examples

### Storing Different Types in the Same Column

A `VARIANT` column can hold values of different types across rows:

<SqlLogicTest id="reference/sql/types/variant/example_001" />

A `VARIANT` column can hold `DECIMAL` values of different widths and scales. Each value keeps its scale when converted to text.

### Checking the Type of a Value

Use `variant_typeof` to inspect the underlying type of each row:

<SqlLogicTest id="reference/sql/types/variant/example_002" />

### Extracting Fields from Nested Variants

Fields can be extracted from nested `VARIANT` values using dot notation or the `variant_extract` function:

<SqlLogicTest id="reference/sql/types/variant/example_003" />

<SqlLogicTest id="reference/sql/types/variant/example_004" />

## Casting

A `VARIANT` casts to every type but a [`UNION`](./union.md). Each row converts by the type of its own value, so a column of numbers and strings can be read as one type. A row that doesn't convert ends the statement with an error, and with `TRY_CAST` only this row is `NULL`:

<SqlLogicTest id="reference/sql/types/variant/cast_rows" />

Objects and arrays convert to nested types:

| Value | Type | Result |
|---|---|---|
| Object | `STRUCT` | Each field takes the value with its name, or, when there is none, the one whose name differs only in case. A field that the object lacks is `NULL`. An object with none of the fields doesn't convert |
| Object | `MAP` | One entry for every key, in the order of the keys |
| Array | A list, or a fixed-size array of the same length | Each element converts by its own type |
| Array | `TUPLE` | The first elements, one for each field |
| Array of objects with a `key` and a `value` | `MAP` | One entry for every object |

<SqlLogicTest id="reference/sql/types/variant/cast_objects" />

Every value casts to `JSON` and to `TEXT`. A string stays a string in `JSON`, also when it holds a JSON document. A cast to a nested type reads the string as [text of this type](../expressions/casting.md#lists-arrays-and-maps):

<SqlLogicTest id="reference/sql/types/variant/cast_strings" />

## Comparing and Sorting

Numbers compare by value, whatever their types are. An `INTEGER`, a `DECIMAL` and a `DOUBLE` that hold the same number are equal in conditions, in joins and in `GROUP BY`, also inside arrays and objects. `ORDER BY` sorts them together:

<SqlLogicTest id="reference/sql/types/variant/sort_numbers" />

The string `'20'` is not a number, so a comparison with `20` doesn't find it:

<SqlLogicTest id="reference/sql/types/variant/compare_number" />

A `REAL` or a `DOUBLE` counts as the decimal number it prints as, so `0.1::REAL` is equal to `0.1`. `NaN` is equal to itself and greater than every other number, `Infinity` included.

Values of different kinds are never equal and sort by kind: booleans, numbers, strings, `BYTEA`, `UUID`, dates and timestamps, timestamps with time zone, times, times with time zone, intervals, geometries, bit strings, arrays, objects.

## Parquet Support

SereneDB supports reading and writing `VARIANT` types from [Parquet files](../../../data/formats/parquet.md), including _shredding,_ a technique that stores nested data as flat values for more efficient access.

### Writing VARIANT to Parquet

When writing `VARIANT` columns to Parquet, SereneDB can automatically shred (decompose) the variant data into typed columns based on the structure of the first row group. This auto-shredding improves read performance by enabling predicate pushdown and efficient column access.

To explicitly provide a schema for shredding, use the `SHREDDING` copy option:

<SqlLogicTest id="reference/sql/types/variant/example_005" />

### Reading Snowflake VARIANT from Parquet

SereneDB can read shredded `VARIANT` Parquet files produced by Snowflake, automatically reconstructing the variant values from the shredded columns.
