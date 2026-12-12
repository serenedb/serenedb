---
title: "Literal Types: NULL, numeric and string literals"
sidebar_label: Literal Types
description: "Write NULL, numeric and string literals in SQL. Use hex or binary integers, underscores between digits, and escape or dollar-quoted strings."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB has special literal types for representing `NULL`, integer and string literals in queries. These have their own binding and conversion rules.

## Null Literals

The `NULL` literal is denoted with the keyword `NULL`. The `NULL` literal can be implicitly converted to any other type.

## Integer Literals

Integer literals are denoted as a sequence of one or more decimal digits. At runtime, these result in values of the `INTEGER_LITERAL` type. `INTEGER_LITERAL` types can be implicitly converted to any [fixed-width integer type](../../reference/sql/types/numeric.md#fixed-width-integer-types) in which the value fits. For example, the integer literal `42` can be implicitly converted to a `TINYINT`, but the integer literal `1000` cannot be.

Integer literals can also be written in hexadecimal, octal or binary notation, with the prefix `0x`, `0o` or `0b` in either case: `0xFF` is `255`, `0o17` is `15` and `0b101` is `5`. Such a literal takes the type of the decimal literal with the same value: `0x7FFF_FFFF` is an `INTEGER`, `0x8000_0000` a `BIGINT`. Every letter, digit and underscore after the prefix belongs to the literal, so `0x1G`, `0o8` and `0x1_` are errors rather than a number followed by a column alias. A string in hexadecimal or binary notation can be cast to an integer type too, e.g., `'0xFF'::INT = 255`.

A prefix, underscores and leading zeros are only ways of writing the number: `0x10`, `1_6` and `016` are the literal `16`. So `a + 0x10` in a select list matches `GROUP BY a + 16`, and the definition of a view, a column default or a check constraint shows `16`. A literal with a prefix and a value above `18446744073709551615` is kept as it is written.

## Other Numeric Literals

Non-integer numeric literals can be denoted with decimal notation, using the period character (`.`) to separate the integer part and the decimal part of the number.
The integer part may be omitted (for example, `.50`), but the decimal part may not: a trailing-dot literal such as `2.` is rejected with a syntax error.

<SqlLogicTest id="sql/data_types/literal_types/example_001" />

Non-integer numeric literals can also be denoted using [_E notation_](https://en.wikipedia.org/wiki/Scientific_notation#E_notation). In E notation, an integer or decimal literal is followed by an exponential part, which is denoted by `e` or `E`, followed by a literal integer indicating the exponent.
The exponential part indicates that the preceding value should be multiplied by 10 raised to the power of the exponent:

<SqlLogicTest id="sql/data_types/literal_types/example_002" />

## Underscores in Numeric Literals

SereneDB's SQL dialect allows using the underscore character `_` in numeric literals as an optional separator. The rules for using underscores are as follows:

-   Underscores are allowed in integer, decimal, hexadecimal, octal and binary notation.
-   Underscores cannot be the first or last character in a literal.
-   Underscores have to have an integer/numeric part on either side of them, i.e., there cannot be multiple underscores in a row and underscores cannot appear immediately before or after a decimal or exponent.
-   In hexadecimal, octal and binary notation, an underscore may also directly follow the prefix, as in `0x_FF`.

Examples:

<SqlLogicTest id="sql/data_types/literal_types/example_003" />

## String Literals

String literals are delimited using single quotes (`'`, apostrophe) and result in `STRING_LITERAL` values. Note that double quotes (`"`) cannot be used as string delimiter character: instead, double quotes are used to delimit [quoted identifiers](../../reference/sql/identifiers-and-keywords.md#identifiers).

### String Literal Concatenation

As in PostgreSQL, adjacent string literals are concatenated when the whitespace between them contains at least one newline:

<SqlLogicTest id="sql/data_types/literal_types/example_004" />

On a single line, placing two single-quoted literals next to each other is a syntax error:

<SqlLogicTest id="sql/data_types/literal_types/example_006" />

To concatenate strings anywhere, use the `||` operator explicitly:

<SqlLogicTest id="sql/data_types/literal_types/example_005" />

### Implicit String Conversion

`STRING_LITERAL` instances can be implicitly converted to _any_ other type.

For example, we can compare string literals with dates:

<SqlLogicTest id="sql/data_types/literal_types/example_007" />

However, we cannot compare `VARCHAR` values with dates.

<SqlLogicTest id="sql/data_types/literal_types/example_008" />

A string literal compared with a column takes the column's type, so against a `NUMERIC(p, s)` column it is rounded to the column's scale before the comparison. An untyped query parameter takes the column's type the same way, as does each element of an untyped array compared through `ANY` or `ALL`. Cast the literal or the parameter to compare its exact value:

<SqlLogicTest id="sql/data_types/literal_types/example_013" />

### Escape String Literals

To escape a single quote (apostrophe) character in a string literal, use `''`. For example, `SELECT '''' AS s` returns `'`.

To enable some common escape sequences, such as `\n` for the newline character, prefix a string literal with `e` (or `E`).

<SqlLogicTest id="sql/data_types/literal_types/example_009" />

The following backslash escape sequences are supported:

| Escape sequence | Name            | ASCII code |
| :-------------- | :-------------- | ---------: |
| `\b`            | backspace       |          8 |
| `\f`            | form feed       |         12 |
| `\n`            | newline         |         10 |
| `\r`            | carriage return |         13 |
| `\t`            | tab             |          9 |

`\uXXXX` and `\UXXXXXXXX` write the Unicode character with that hexadecimal code point, so `E'\u00e9'` is `é`, and two `\u` escapes that form a surrogate pair write one character. An escape with fewer hexadecimal digits, a lone surrogate, code point zero or a code point above `U+10FFFF` is an error.

### Dollar-Quoted String Literals

SereneDB supports dollar-quoted string literals, which are surrounded by double-dollar symbols (`$$`):

<SqlLogicTest id="sql/data_types/literal_types/example_010" />

<SqlLogicTest id="sql/data_types/literal_types/example_011" />

Even more, you can insert alphanumeric tags in the double-dollar symbols to allow for the use of regular double-dollar symbols _within_ the string literal:

<SqlLogicTest id="sql/data_types/literal_types/example_012" />

Dollar-quoted string literals cannot be concatenated implicitly; use the `||` operator to join them.
