---
redirect_from:
    - /docs/sql/data_types/text
title: "Text type: VARCHAR, TEXT and strings"
sidebar_label: Text
description: "Store strings in VARCHAR columns, also called TEXT or STRING. Limit length with a CHECK constraint, pick a compression codec, and write special characters."
split: headings
sidebar_position: 2
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

In SereneDB, strings can be stored in the `VARCHAR` field.
The field allows storage of Unicode characters. Internally, the data is encoded as UTF-8.

| Name         | Aliases                                        | Description                                                                                                   |
| :----------- | :--------------------------------------------- | :------------------------------------------------------------------------------------------------------------ |
| `VARCHAR`    | `CHAR`, `BPCHAR`, `STRING`, `TEXT`             | Variable-length character string                                                                              |
| `VARCHAR(n)` | `CHAR(n)`, `BPCHAR(n)`, `STRING(n)`, `TEXT(n)` | Variable-length character string. The maximum length `n` has no effect and is only provided for compatibility |

## Specifying a Length Limit

Specifying the length for the `VARCHAR`, `STRING` and `TEXT` types is not required and has no effect on the system. Specifying the length will not improve performance or reduce storage space of the strings in the database. These variants are supported for compatibility with other systems that do require a length to be specified for strings.

`CHAR(n)` and `BPCHAR(n)` differ from PostgreSQL. PostgreSQL pads a `character(n)` value with spaces to `n` characters, truncates a longer value in a cast and rejects it on insert, and ignores trailing spaces when it compares two of them. In SereneDB they are `VARCHAR`: a value is stored as written, `'abcdef'::CHAR(3)` keeps all six characters, and `'ab'::CHAR(3) = 'ab  '::CHAR(3)` is `false`. Use a `CHECK` constraint, as below, to enforce a length, and `rpad` or `rtrim` where a query relies on padding.

If you wish to restrict the number of characters in a `VARCHAR` column for data integrity reasons the `CHECK` constraint should be used, for example:

<SqlLogicTest id="reference/sql/types/text/example_001" />

The `VARCHAR` field allows storage of Unicode characters. Internally, the data is encoded as UTF-8.

## Specifying a Compression Type

You can specify a compression type for a string with the `USING COMPRESSION` clause.
For example, to apply zstd compression, run:

<SqlLogicTest id="reference/sql/types/text/example_002" />

The codecs a text column takes, and the level some of them accept, are listed in [Columnstore Storage & Compression](../../../data/compression.md#codecs).

## Text Type Values

Values of the text type are character strings, also known as string values or simply strings. At runtime, string values are constructed in one of the following ways:

-   referencing columns whose declared or implied type is the text data type
-   [string literals](./index.md#string-literals)
-   [casting](../expressions/casting.md#explicit-casting) expressions to a text type
-   applying a [string operator](../functions/text.md#text-functions-and-operators), or invoking a function that returns a text type value

## Strings with Special Characters

To use special characters in a string, use [escape string literals](./index.md#escape-string-literals) or [dollar-quoted string literals](./index.md#dollar-quoted-string-literals). Alternatively, you can use concatenation and the [`chr` character function](../functions/text.md):

<SqlLogicTest id="reference/sql/types/text/example_003" />

## Functions

See [Text Functions](../functions/text.md) and [Pattern Matching](../functions/pattern-matching.md).
