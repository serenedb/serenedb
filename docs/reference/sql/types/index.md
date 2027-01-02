---
redirect_from:
    - /docs/sql/data_types
    - /docs/sql/data_types/literal_types
title: "SQL data types and literals"
sidebar_label: Data types
description: "Look up every SQL data type in SereneDB with its aliases, compare the nested types, and write literals for numbers, strings, NULL and typed constants."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Every column, expression and literal in SereneDB has a data type. This page lists the built-in types, compares the nested types and shows how to write values directly in a query.

## General-Purpose Data Types

The table lists each built-in type with its other names. A query can use any name in the Aliases column in place of the type name. Most aliases are not part of the SQL standard, so other database systems may reject them.

`SMALLSERIAL`, `SERIAL` and `BIGSERIAL`, also written `SERIAL2`, `SERIAL4` and `SERIAL8`, are not aliases: each declares the corresponding integer type, attaches a sequence to the column, makes it `NOT NULL` and defaults it to the next value of that sequence, so the column can't also declare `NULL` or a `DEFAULT`. They declare columns only, in [`CREATE TABLE`](../statements/create-table.md) or [`ALTER TABLE ... ADD COLUMN`](../statements/alter-table.md#add-column), and can't be used as a type anywhere else, such as in a cast. The sequence is named `⟨table⟩_⟨column⟩_seq`, with a number appended when that name is taken, and `pg_get_serial_sequence('⟨table⟩', '⟨column⟩')` returns it. It belongs to the table's owner, gets the owner's default privileges for sequences, changes owner only with the table through `ALTER TABLE ... OWNER TO`, and is dropped with the column or the table.

A domain is a named type over one of these types with constraints that every value must meet; [`CREATE DOMAIN`](../statements/create-domain.md) creates one.

| Name | Aliases | Description |
| :--- | :--- | :--- |
| `BIGINT` | `INT8`, `LONG`, `INT64` | Signed integer, 8 bytes |
| `BIGNUM` | `VARINT` | Integer of any length |
| `BIT` | `BITSTRING` | Sequence of 1s and 0s, see [Binary](./binary.md) and [bit string functions](../functions/binary.md) |
| `BLOB` | `BYTEA`, `BINARY`, `VARBINARY` | Binary data of any length, see [Binary](./binary.md) |
| `BOOLEAN` | `BOOL`, `LOGICAL` | `true` or `false`, see [Boolean](./boolean.md) |
| `BOX2D`, `BOX3D` | | Bounding box of a shape, see [boxes](../functions/geometry.md#boxes) |
| `CIDR` | | IPv4 or IPv6 network address, see [Inet](./inet.md#cidr) |
| `DATE` | | Calendar day, see [Dates](./date-and-time.md#dates) |
| `DECIMAL(prec, scale)` | `NUMERIC(prec, scale)`, `DEC(prec, scale)` | Exact number with `prec` digits in total and `scale` digits after the point; without them, `prec` is 38 and `scale` is 10 |
| `DOUBLE` | `FLOAT8` | Floating-point number, 8 bytes |
| `ENUM` | | Value from a fixed set of names, declared with [`CREATE TYPE`](../statements/create-type.md), see [Enum](./enum.md) |
| `FLOAT` | `FLOAT4`, `REAL` | Floating-point number, 4 bytes |
| `GEOGRAPHY` | | Shape on the globe, in longitudes and latitudes, see [Geography](./geography.md) |
| `GEOMETRY` | | Planar geometry with an optional coordinate reference system, see [Geometry](./geometry.md) |
| `HUGEINT` | `INT128` | Signed integer, 16 bytes |
| `INET` | | IPv4 or IPv6 host address with an optional netmask, see [Inet](./inet.md) |
| `INTEGER` | `INT4`, `INT`, `SIGNED`, `INT32` | Signed integer, 4 bytes |
| `INTERVAL` | | Length of time, see [Intervals](./date-and-time.md#intervals) |
| `JSON` | | [JSON](./json.md) document |
| `OID` | | Integer that holds the same values as `BIGINT`; `typeof` reports it as `oid` |
| `SMALLINT` | `INT2`, `SHORT`, `INT16` | Signed integer, 2 bytes |
| `TIME` | | Time of day without a time zone, see [Times of day](./date-and-time.md#times-of-day) |
| `TIME WITH TIME ZONE` | `TIMETZ` | Time of day with a UTC offset |
| `TIME_NS` | | Time of day in nanoseconds |
| `TIMESTAMP` | `DATETIME`, `TIMESTAMP_US` | Date and time of day, see [Timestamps](./date-and-time.md#timestamps) |
| `TIMESTAMP WITH TIME ZONE` | `TIMESTAMPTZ` | Moment in time, shown in the session time zone |
| `TIMESTAMP_MS` | | Timestamp in milliseconds |
| `TIMESTAMP_NS` | | Timestamp in nanoseconds |
| `TIMESTAMP_S` | | Timestamp in seconds |
| `TIMESTAMPTZ_NS` | | Moment in time in nanoseconds |
| `TIME_STAMP` | | Holds the same values as `TIMESTAMPTZ`; `typeof` reports it as `time_stamp` |
| `TINYINT` | `INT1` | Signed integer, 1 byte |
| `TSQUERY` | | Parsed full-text query, see [TSQUERY](./tsquery.md) and [Full-text search functions](../functions/search/full-text.md) |
| `UBIGINT` | `UINT64` | Unsigned integer, 8 bytes |
| `UHUGEINT` | `UINT128` | Unsigned integer, 16 bytes |
| `UINTEGER` | `UINT32` | Unsigned integer, 4 bytes |
| `USMALLINT` | `UINT16` | Unsigned integer, 2 bytes |
| `UTINYINT` | `UINT8` | Unsigned integer, 1 byte |
| `UUID` | `GUID` | [Universally unique identifier](./numeric.md#universally-unique-identifiers-uuids) |
| `VARCHAR` | `CHAR`, `BPCHAR`, `TEXT`, `STRING`, `NVARCHAR` | Text of any length, see [Text](./text.md) |

Many types convert to each other, some on their own and others only with a cast. [Casting](../expressions/casting.md) lists the rules.

## Nested / Composite Types

A nested type holds several values in one field. SereneDB has seven of them, and they differ in what each row may contain:

| Name | What it holds | What can differ between rows | Value | Column type |
| :--- | :--- | :--- | :--- | :--- |
| [`ARRAY`](./arrays-and-lists.md#arrays) | A fixed number of values of one type, in order | Nothing: every row has the same element type and length | `[1, 2, 3]` | `INTEGER[3]` |
| [`LIST`](./arrays-and-lists.md#lists) | Any number of values of one type, in order | The number of elements | `[1, 2, 3]` | `INTEGER[]` |
| [`MAP`](./map.md) | Pairs of keys and values; all keys share one type and all values share one type, and the two types may differ | The keys | `map([1, 2], ['a', 'b'])` | `MAP(INTEGER, VARCHAR)` |
| [`STRUCT`](./struct-and-row.md#structs) | Named fields, with text names and a type of its own for each field | Nothing: every row has the same field names | `{'i': 42, 'j': 'a'}` | `STRUCT(i INTEGER, j VARCHAR)` |
| [`TUPLE`](./struct-and-row.md#tuples) | Fields without names, each with a type of its own | Nothing: every row has the same number of fields and the same type at each position | `row(1, 'a')` | `TUPLE(INTEGER, VARCHAR)` |
| [`UNION`](./union.md) | One value out of several possible types, with a tag that names the type in use | The type in use | `union_value(num := 2)` | `UNION(num INTEGER, text VARCHAR)` |
| [`VARIANT`](./variant.md) | Any value, which carries its own type | The type of the value | `42::VARIANT` | `VARIANT` |

### Rules for Case Sensitivity

Upper and lower case matter in the keys of a `MAP`. The field names of a `STRUCT` and the tags of a `UNION` follow the rules for names: without quotes they fold to lowercase. [Keys in nested values](../identifiers-and-keywords.md#case-sensitivity-of-keys-in-nested-data-structures) has examples.

## Nesting

`ARRAY`, `LIST`, `MAP`, `STRUCT`, `TUPLE` and `UNION` can contain each other to any depth, as long as each level follows the rules of its type.

A struct with list fields:

<SqlLogicTest id="reference/sql/types/index/example_001" />

A map whose values are lists:

<SqlLogicTest id="reference/sql/types/index/example_002" />

A list of structs:

<SqlLogicTest id="reference/sql/types/index/example_003" />

## Performance Implications

Data types affect how fast queries run. The [Performance Guide](../../../analytics/performance/schema-and-indexes.md) explains how to choose them.

## Literals {#literals}

A literal is a value written directly in a query, such as `42`, `19.99`, `'desk lamp'` or `NULL`. Numbers are written as digits, and text goes between single quotes. A type name before the quotes makes a value of that type, such as a date:

<SqlLogicTest id="reference/sql/types/index/overview" />

The form of a literal decides its type:

| Literal | Examples | Type |
| --- | --- | --- |
| [Integer](#integer-literals) | `42`, `1_000_000`, `0xFF` | `INTEGER`, or a larger integer type |
| [Decimal number](#other-numeric-literals) | `19.99`, `.5` | `DECIMAL` |
| [Number with an exponent](#other-numeric-literals) | `1.5e3` | `DOUBLE` |
| [String](#string-literals) | `'desk lamp'`, `E'a\nb'`, `$$It's$$` | `VARCHAR`, also called `TEXT` |
| [Truth value](./boolean.md) | `TRUE`, `FALSE` | `BOOLEAN` |
| [`NULL`](#null-literals) | `NULL` | The type that its place in the query needs |
| [Typed constant](#typed-constants) | `DATE '2024-03-15'` | The type before the quotes |
| [Bytes and bits](./binary.md) | `X'1F2E'`, `B'101'` | `BYTEA`, `BIT` |

Values of nested types are built from other values. `[1, 2]` is a [list](./arrays-and-lists.md#lists), `{'width': 30}` a [struct](./struct-and-row.md#structs) and `MAP {'width': 30}` a [map](./map.md).

### NULL {#null-literals}

The keyword `NULL` stands for a missing value. It converts to every type on its own, so the same `NULL` fits a number, a text or a date column. [NULL values](./nulls.md) describes how comparisons, functions and sorts treat it.

### Integer literals {#integer-literals}

Digits without a decimal point are an integer literal. Its type is the first of these types that can hold the value:

| Type | Largest value |
| --- | --- |
| `INTEGER` | 2147483647 |
| `BIGINT` | 9223372036854775807 |
| `HUGEINT` | 170141183460469231731687303715884105727 |
| `UHUGEINT` | 340282366920938463463374607431768211455 |

A larger number is a [`BIGNUM`](./numeric.md#variable-length-integers), which a client receives as a `numeric`.

Next to a value of another integer type, the literal takes that type when the type can hold it. `stock` is a `SMALLINT` column, so `stock + 1` is a `SMALLINT`. `100000` is too large for a `SMALLINT` and makes the result an `INTEGER`:

<SqlLogicTest id="reference/sql/types/index/products" />

The result has to fit the type too. Here the literal `1` is a `SMALLINT`, so the first sum overflows. Cast one of the values to a larger type when the result doesn't fit:

<SqlLogicTest id="reference/sql/types/index/small_type_overflow" />

#### Hexadecimal, octal and binary integers {#other-bases}

The prefix `0x` starts a hexadecimal number, `0o` an octal number and `0b` a binary number. Letter case doesn't matter:

<SqlLogicTest id="reference/sql/types/index/other_bases" />

A number with a prefix has the same type as the decimal number of the same value: `0x7FFF_FFFF` is an `INTEGER`, and `0x8000_0000` is a `BIGINT`. Every letter and digit that follows the prefix belongs to the number, so a character that isn't a digit of that base is an error:

<SqlLogicTest id="reference/sql/types/index/other_bases_error" />

A string in one of these forms casts to an integer type:

<SqlLogicTest id="reference/sql/types/index/other_bases_text" />

A prefix, underscores and leading zeros only change how a number is written: `0x10`, `1_6` and `016` are the literal `16`. So `a + 0x10` in a select list matches `GROUP BY a + 16`, and the definition of a view, a column default or a check constraint shows `16`. A number with a prefix and a value above `18446744073709551615` is kept as it is written.

### Decimal numbers and exponents {#other-numeric-literals}

A number with a decimal point is a [`DECIMAL`](./numeric.md#fixed-point-decimals) that has the digits as written. The digits before the point or after it can be left out:

<SqlLogicTest id="reference/sql/types/index/decimals" />

An `e` or `E` and an integer after a number multiply it by a power of ten, in [E notation](https://en.wikipedia.org/wiki/Scientific_notation#E_notation). `1.5e3` is 1.5 times 1000, and `25E-2` is 25 divided by 100. Such a number is a [`DOUBLE`](./numeric.md#floating-point-types):

<SqlLogicTest id="reference/sql/types/index/exponents" />

A `DECIMAL` is exact. A `DOUBLE` is rounded after about 15 digits, which shows in comparisons:

<SqlLogicTest id="reference/sql/types/index/exact_decimals" />

A number with a decimal point and more than 38 digits is also a `DOUBLE`.

### Underscores in numbers {#underscores-in-numeric-literals}

Underscores split a long number into groups of digits. They don't change its value:

<SqlLogicTest id="reference/sql/types/index/underscores" />

These rules apply to integers, decimal numbers and numbers with a prefix:

- An underscore goes between two digits. It can't start or end the number, and only one can stand between two digits.
- An underscore can't be next to a decimal point or an exponent.
- One underscore can follow the prefix `0x`, `0o` or `0b`, as in `0x_FF`.

### String literals {#string-literals}

A string literal is text between single quotes. Write a single quote inside the text twice:

<SqlLogicTest id="reference/sql/types/index/quotes" />

A backslash is an ordinary character, so `'a\tb'` has four characters. `''` is a string without characters, and `'' IS NULL` is `false`.

Double quotes are for the [names of columns and tables](../identifiers-and-keywords.md#identifiers). Text in double quotes is read as a name, so it fails when there is no such column:

<SqlLogicTest id="reference/sql/types/index/double_quotes" />

#### Join strings {#string-literal-concatenation}

String literals with a line break between them become one string, as in PostgreSQL:

<SqlLogicTest id="reference/sql/types/index/adjacent" />

Without the line break, the second string is a syntax error:

<SqlLogicTest id="reference/sql/types/index/adjacent_error" />

The `||` operator joins strings anywhere:

<SqlLogicTest id="reference/sql/types/index/concatenation" />

#### Escape sequences: E'...' {#escape-string-literals}

With an `E` or `e` before the quotes, a backslash starts an escape sequence, such as `\n` for a line break. The result below shows the line break as `\n` again:

<SqlLogicTest id="reference/sql/types/index/escapes" />

| Sequence | Meaning |
| --- | --- |
| `\b` | Backspace, ASCII 8 |
| `\t` | Tab, ASCII 9 |
| `\n` | Line feed, ASCII 10 |
| `\v` | Vertical tab, ASCII 11 |
| `\f` | Form feed, ASCII 12 |
| `\r` | Carriage return, ASCII 13 |
| `\\` | Backslash |
| `\'` | Single quote |
| `\xhh` | The byte with this hexadecimal value, in one or two digits |
| `\ooo` | The byte with this octal value, in one to three digits |
| `\uXXXX` | The Unicode character with this code point, in exactly four hexadecimal digits |
| `\UXXXXXXXX` | The Unicode character with this code point, in exactly eight hexadecimal digits |

A backslash before any other character is dropped, so `E'\q'` is `q`. Two `\u` sequences that form a surrogate pair write one character.

A string that goes on after a line break needs the `E` only once. Every escape sequence has to end in the part it starts in:

<SqlLogicTest id="reference/sql/types/index/escapes_continued" />

These sequences fail:

| Cause | Error |
| --- | --- |
| Too few digits after `\u` or `\U` | `invalid Unicode escape` |
| One half of a surrogate pair | `invalid Unicode surrogate pair` |
| Code point zero, or one above `U+10FFFF` | `invalid Unicode escape value` |
| A zero byte, such as `\000` | `Null character not permitted in escape string literal` |
| Bytes that aren't valid UTF-8, such as `\xff` | `Invalid UTF-8 in escape string literal at byte offset 0: byte mismatch` |

#### Unicode escapes: U&'...' {#unicode-escape-string-literals}

With `U&` or `u&` before the quotes, a backslash starts the code point of a Unicode character, in exactly four hexadecimal digits, or in exactly six after a plus sign. `UESCAPE` after the string chooses another escape character. A doubled escape character stands for itself, and all other sequences, such as `\n`, are errors:

<SqlLogicTest id="reference/sql/types/index/unicode_escapes" />

There can't be a space between `U`, `&` and the quote: `u & '1'` is the operator `&` on a column `u`. The escape character is a single one, and not a hexadecimal digit, a plus sign, a quote or white space. A name can be written [in the same way](../identifiers-and-keywords.md).

#### Dollar-quoted strings {#dollar-quoted-string-literals}

Text between two pairs of dollar signs, written as `$$`, needs no escapes. Quotes, backslashes and line breaks stand for themselves:

<SqlLogicTest id="reference/sql/types/index/dollar_quotes" />

If the text contains `$$`, put the same tag between the dollar signs at the start and at the end. A tag has letters, digits and underscores, and it doesn't start with a digit:

<SqlLogicTest id="reference/sql/types/index/dollar_tag" />

A line break doesn't join dollar-quoted strings. Join them with `||`.

#### Strings as values of other types {#implicit-string-conversion}

A string literal takes the type that its place in the query needs. Next to a `DATE` column, it is a date:

<SqlLogicTest id="reference/sql/types/index/string_takes_type" />

A value that already has the type `TEXT` doesn't convert this way in a comparison such as `>`:

<SqlLogicTest id="reference/sql/types/index/text_comparison_error" />

Compared with a `NUMERIC(p, s)` column, the string is rounded to the scale of the column first. Cast it to `NUMERIC` to compare all of its digits:

<SqlLogicTest id="reference/sql/types/index/column_scale" />

A query parameter without a type takes the type of the column in the same way. So does each element of a parameter that holds an untyped array, as in `price = ANY($1)`.

Error messages call the type of a string literal `STRING_LITERAL` and that of an integer literal `INTEGER_LITERAL`. [Implicit casts](../expressions/casting.md#implicit-casting) describes the conversions in function calls and operators.

### Typed constants: DATE '...' and INTERVAL '...' {#typed-constants}

A type name before a string literal gives a value of that type. The string has to be in a form that the type accepts:

<SqlLogicTest id="reference/sql/types/index/typed_constants" />

This form takes only a string literal. To convert a column or another expression, use [`CAST` or `::`](../expressions/casting.md).
