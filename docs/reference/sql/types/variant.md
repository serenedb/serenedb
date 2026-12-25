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

A field of the rows that an [inverted index](../../../search/json.md) finds reads faster from `VARIANT`. In a scan of the whole table, a field reads faster from `JSON`, and whole documents returned as text come back many times faster from `JSON`.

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

## Parquet Support

SereneDB supports reading and writing `VARIANT` types from [Parquet files](../../../data/formats/parquet.md), including _shredding,_ a technique that stores nested data as flat values for more efficient access.

### Writing VARIANT to Parquet

When writing `VARIANT` columns to Parquet, SereneDB can automatically shred (decompose) the variant data into typed columns based on the structure of the first row group. This auto-shredding improves read performance by enabling predicate pushdown and efficient column access.

To explicitly provide a schema for shredding, use the `SHREDDING` copy option:

<SqlLogicTest id="reference/sql/types/variant/example_005" />

### Reading Snowflake VARIANT from Parquet

SereneDB can read shredded `VARIANT` Parquet files produced by Snowflake, automatically reconstructing the variant values from the shredded columns.
