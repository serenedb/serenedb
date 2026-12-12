---
title: "SQL literals: numbers, strings, dates and NULL"
sidebar_label: Literal Types
description: "Write SQL literals: integers, decimal and hexadecimal numbers, strings with escapes or dollar quotes, NULL, and typed constants such as DATE '2024-03-15'."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A literal is a value written directly in a query, such as `42`, `19.99`, `'desk lamp'` or `NULL`. Numbers are written as digits, and text goes between single quotes. A type name before the quotes makes a value of that type, such as a date:

<SqlLogicTest id="sql/data_types/literal_types/overview" />

The form of a literal decides its type:

| Literal | Examples | Type |
| --- | --- | --- |
| [Integer](#integer-literals) | `42`, `1_000_000`, `0xFF` | `INTEGER`, or a larger integer type |
| [Decimal number](#other-numeric-literals) | `19.99`, `.5` | `DECIMAL` |
| [Number with an exponent](#other-numeric-literals) | `1.5e3` | `DOUBLE` |
| [String](#string-literals) | `'desk lamp'`, `E'a\nb'`, `$$It's$$` | `VARCHAR`, also called `TEXT` |
| [Truth value](../../reference/sql/types/boolean.md) | `TRUE`, `FALSE` | `BOOLEAN` |
| [`NULL`](#null-literals) | `NULL` | The type that its place in the query needs |
| [Typed constant](#typed-constants) | `DATE '2024-03-15'` | The type before the quotes |
| [Bytes and bits](../../reference/sql/types/binary.md) | `X'1F2E'`, `B'101'` | `BYTEA`, `BIT` |

Values of nested types are built from other values. `[1, 2]` is a [list](./list.md), `{'width': 30}` a [struct](./struct.md) and `MAP {'width': 30}` a [map](../../reference/sql/types/map.md).

## NULL {#null-literals}

The keyword `NULL` stands for a missing value. It converts to every type on its own, so the same `NULL` fits a number, a text or a date column. [NULL values](../../reference/sql/types/nulls.md) describes how comparisons, functions and sorts treat it.

## Integer literals {#integer-literals}

Digits without a decimal point are an integer literal. Its type is the first of these types that can hold the value:

| Type | Largest value |
| --- | --- |
| `INTEGER` | 2147483647 |
| `BIGINT` | 9223372036854775807 |
| `HUGEINT` | 170141183460469231731687303715884105727 |
| `UHUGEINT` | 340282366920938463463374607431768211455 |

A larger number is a [`BIGNUM`](../../reference/sql/types/numeric.md#variable-length-integers). Selecting it fails with `Type 'BIGNUM' is not supported`, so cast it to `TEXT` in the `SELECT` list.

Next to a value of another integer type, the literal takes that type when the type can hold it. `stock` is a `SMALLINT` column, so `stock + 1` is a `SMALLINT`. `100000` is too large for a `SMALLINT` and makes the result an `INTEGER`:

<SqlLogicTest id="sql/data_types/literal_types/products" />

The result has to fit the type too. Cast one of the values to a larger type when it doesn't:

<SqlLogicTest id="sql/data_types/literal_types/small_type_overflow" />

In PostgreSQL, the first sum works, because the literal `1` is always an `integer` there.

### Hexadecimal, octal and binary integers {#other-bases}

The prefix `0x` starts a hexadecimal number, `0o` an octal number and `0b` a binary number. Letter case doesn't matter:

<SqlLogicTest id="sql/data_types/literal_types/other_bases" />

A number with a prefix has the same type as the decimal number of the same value: `0x7FFF_FFFF` is an `INTEGER`, and `0x8000_0000` is a `BIGINT`. Every letter and digit that follows the prefix belongs to the number, so a character that isn't a digit of that base is an error:

<SqlLogicTest id="sql/data_types/literal_types/other_bases_error" />

A string in one of these forms casts to an integer type:

<SqlLogicTest id="sql/data_types/literal_types/other_bases_text" />

A prefix, underscores and leading zeros only change how a number is written: `0x10`, `1_6` and `016` are the literal `16`. So `a + 0x10` in a select list matches `GROUP BY a + 16`, and the definition of a view, a column default or a check constraint shows `16`. A number with a prefix and a value above `18446744073709551615` is kept as it is written.

## Decimal numbers and exponents {#other-numeric-literals}

A number with a decimal point is a [`DECIMAL`](../../reference/sql/types/numeric.md#fixed-point-decimals) that has the digits as written. The digits before the point or after it can be left out:

<SqlLogicTest id="sql/data_types/literal_types/decimals" />

An `e` or `E` and an integer after a number multiply it by a power of ten. `1.5e3` is 1.5 times 1000, and `25E-2` is 25 divided by 100. Such a number is a [`DOUBLE`](../../reference/sql/types/numeric.md#floating-point-types):

<SqlLogicTest id="sql/data_types/literal_types/exponents" />

A `DECIMAL` is exact. A `DOUBLE` is rounded after about 15 digits, which shows in comparisons:

<SqlLogicTest id="sql/data_types/literal_types/exact_decimals" />

A number with a decimal point and more than 38 digits is also a `DOUBLE`. In PostgreSQL, a number with an exponent is an exact `numeric`.

## Underscores in numbers {#underscores-in-numeric-literals}

Underscores split a long number into groups of digits. They don't change its value:

<SqlLogicTest id="sql/data_types/literal_types/underscores" />

These rules apply to integers, decimal numbers and numbers with a prefix:

- An underscore goes between two digits. It can't start or end the number, and only one can stand between two digits.
- An underscore can't be next to a decimal point or an exponent.
- One underscore can follow the prefix `0x`, `0o` or `0b`, as in `0x_FF`.

## String literals {#string-literals}

A string literal is text between single quotes. Write a single quote inside the text twice:

<SqlLogicTest id="sql/data_types/literal_types/quotes" />

A backslash is an ordinary character, so `'a\tb'` has four characters. `''` is a string without characters, and `'' IS NULL` is `false`.

Double quotes are for the [names of columns and tables](../../reference/sql/identifiers-and-keywords.md#identifiers). Text in double quotes is read as a name, so it fails when there is no such column:

<SqlLogicTest id="sql/data_types/literal_types/double_quotes" />

### Join strings {#string-literal-concatenation}

String literals with a line break between them become one string, as in PostgreSQL:

<SqlLogicTest id="sql/data_types/literal_types/adjacent" />

Without the line break, the second string is a syntax error:

<SqlLogicTest id="sql/data_types/literal_types/adjacent_error" />

The `||` operator joins strings anywhere:

<SqlLogicTest id="sql/data_types/literal_types/concatenation" />

### Escape sequences: E'...' {#escape-string-literals}

With an `E` or `e` before the quotes, a backslash starts an escape sequence, such as `\n` for a line break. The result below shows the line break as `\n` again:

<SqlLogicTest id="sql/data_types/literal_types/escapes" />

| Sequence | Meaning |
| --- | --- |
| `\b` | Backspace, ASCII 8 |
| `\t` | Tab, ASCII 9 |
| `\n` | Line feed, ASCII 10 |
| `\f` | Form feed, ASCII 12 |
| `\r` | Carriage return, ASCII 13 |
| `\\` | Backslash |
| `\'` | Single quote |
| `\xhh` | The byte with this hexadecimal value, in one or two digits |
| `\ooo` | The byte with this octal value, in one to three digits |
| `\uXXXX` | The Unicode character with this code point, in exactly four hexadecimal digits |
| `\UXXXXXXXX` | The Unicode character with this code point, in exactly eight hexadecimal digits |

A backslash before any other character is dropped, so `E'\q'` is `q`. Two `\u` sequences that form a surrogate pair write one character.

These sequences fail:

| Cause | Error |
| --- | --- |
| Too few digits after `\u` or `\U` | `invalid Unicode escape` |
| One half of a surrogate pair | `invalid Unicode surrogate pair` |
| Code point zero, or one above `U+10FFFF` | `invalid Unicode escape value` |
| A zero byte, such as `\000` | `Null character not permitted in escape string literal` |
| Bytes that aren't valid UTF-8, such as `\xff` | `Invalid UTF-8 in escape string literal at byte offset 0: byte mismatch` |

The `U&'...'` strings of PostgreSQL are not supported. Use `\u` and `\U` in an `E'...'` string.

### Dollar-quoted strings {#dollar-quoted-string-literals}

Text between two pairs of dollar signs, written as `$$`, needs no escapes. Quotes, backslashes and line breaks stand for themselves:

<SqlLogicTest id="sql/data_types/literal_types/dollar_quotes" />

If the text contains `$$`, put the same tag between the dollar signs at the start and at the end. A tag has letters, digits and underscores, and it doesn't start with a digit:

<SqlLogicTest id="sql/data_types/literal_types/dollar_tag" />

A line break doesn't join dollar-quoted strings. Join them with `||`.

### Strings as values of other types {#implicit-string-conversion}

A string literal takes the type that its place in the query needs. Next to a `DATE` column, it is a date:

<SqlLogicTest id="sql/data_types/literal_types/string_takes_type" />

A value that already has the type `TEXT` doesn't convert this way in a comparison such as `>`:

<SqlLogicTest id="sql/data_types/literal_types/text_comparison_error" />

Compared with a `NUMERIC(p, s)` column, the string is rounded to the scale of the column first. Cast it to `NUMERIC` to compare all of its digits, as PostgreSQL does:

<SqlLogicTest id="sql/data_types/literal_types/column_scale" />

A query parameter without a type takes the type of the column in the same way. So does each element of a parameter that holds an untyped array, as in `price = ANY($1)`.

Error messages call the type of a string literal `STRING_LITERAL` and that of an integer literal `INTEGER_LITERAL`. [Implicit casts](../../reference/sql/expressions/casting.md#implicit-casting) describes the conversions in function calls and operators.

## Typed constants: DATE '...' and INTERVAL '...' {#typed-constants}

A type name before a string literal gives a value of that type. The string has to be in a form that the type accepts:

<SqlLogicTest id="sql/data_types/literal_types/typed_constants" />

This form takes only a string literal. To convert a column or another expression, use [`CAST` or `::`](../../reference/sql/expressions/casting.md).
