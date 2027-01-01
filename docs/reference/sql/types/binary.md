---
redirect_from:
    - /docs/sql/data_types/blob
    - /docs/sql/data_types/bitstring
title: "SQL BLOB and BYTEA types, and BIT strings"
sidebar_label: Binary and bit string types
description: "BYTEA, also called BLOB, stores raw bytes such as files and hashes, written in hex or escape format. BIT stores a string of bits such as B'1011'."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`BYTEA` stores a sequence of bytes of any length, such as the content of a file or a hash. Query results show the bytes in hex, after `\x`:

<SqlLogicTest id="reference/sql/types/binary/files" />

`BIT` stores a sequence of bits, such as a set of flags. See [Bit strings](#bit-strings) below.

## Type names

| Name | Aliases | Description |
| --- | --- | --- |
| `BYTEA` | `BLOB`, `BINARY`, `VARBINARY` | A sequence of bytes. |
| `BIT` | `BITSTRING`, `BIT VARYING`, `VARBIT` | A sequence of bits. |

An alias names the same type: a `BLOB` column is a `BYTEA` column, and clients see a `BIT` column as `bit varying`. The name `BLOB` is short for binary large object.

A `BYTEA` value holds up to 4 GB. [Limits](../../limits.md) gives the largest value a client can send and receive. Keep very large files out of the database: store each file on disk or in [object storage](../../../data/object-storage/index.md), and its path in a `TEXT` column.

`BYTEA` takes no length:

<SqlLogicTest id="reference/sql/types/binary/no_length" />

## Write BYTEA values

A string converts to `BYTEA` in one of two formats:

- Hex format: a string that starts with `\x` holds two hex digits per byte. The digits can be upper or lower case, and whitespace between two bytes is ignored.
- Escape format: in any other string, each character gives its UTF-8 bytes. A backslash and three octal digits from `\000` to `\377` give one byte, and `\\` gives one backslash.

`X'...'` also writes a `BYTEA` value in hex. Here `'caf\303\251'` and `'café'` give the same bytes, because `é` is `\303\251` in UTF-8:

<SqlLogicTest id="reference/sql/types/binary/input" />

`EXPLAIN` shows a binary constant in hex. You can paste the displayed literal into SQL and get the same bytes. In this example the zero byte precedes the letters `a` and `b`, whose hex codes are `61` and `62`.

<SqlLogicTest id="reference/sql/types/binary/plan_literal" />

A hex string fails when it has an odd number of digits or a character that isn't a hex digit:

<SqlLogicTest id="reference/sql/types/binary/input_odd" />

<SqlLogicTest id="reference/sql/types/binary/input_digit" />

Write `\x` once, at the start of the string. A `\x` before each byte fails, because the second backslash isn't a hex digit:

<SqlLogicTest id="reference/sql/types/binary/input_prefix" />

In escape format, a backslash that starts neither `\\` nor three octal digits fails. A Windows path is a common case:

<SqlLogicTest id="reference/sql/types/binary/input_escape" />

## Read BYTEA values

The `bytea_output` setting chooses the text format of `BYTEA` values in query results and in casts to text. `hex`, the default, writes `\x` and two lowercase hex digits per byte. `escape` keeps printable ASCII characters, doubles a backslash and writes every other byte as a backslash and three octal digits:

<SqlLogicTest id="reference/sql/types/binary/output_escape" />

`SET bytea_output` changes the format for the current session. A client that reads results in the binary format of the PostgreSQL protocol receives the bytes themselves, whatever the setting. A client can send a `BYTEA` parameter the same way, or as text in hex or escape format.

## Convert between BYTEA and text

A cast from `BYTEA` to text gives the text that `bytea_output` writes. To read the bytes as UTF-8 text, use `convert_from`:

<SqlLogicTest id="reference/sql/types/binary/to_text" />

These functions convert between `BYTEA` and text:

| Function | Description |
| --- | --- |
| `convert_from(bytes, encoding)` | Reads `bytes` as text in `encoding`, such as `'UTF8'` or `'LATIN1'`. |
| `convert_to(text, encoding)` | The bytes of `text` in `encoding`. |
| `encode(bytes, format)` | `bytes` written as text in `format`: `'hex'`, `'base64'` in lines of 76 characters, or `'escape'`, which writes a zero byte and bytes from 128 as `\` and three octal digits and doubles a backslash. |
| `decode(text, format)` | The bytes that `text` holds in `format`: `'hex'`, `'base64'` or `'escape'`. In `'hex'` and `'base64'`, spaces and line breaks are skipped. |

<SqlLogicTest id="reference/sql/types/binary/encode" />

<a id="functions"></a>

[Blob functions](../functions/binary.md) lists the other functions on `BYTEA` values, such as `octet_length`, `substring` and `sha256`.

## Sort and compare BYTEA values

`BYTEA` values compare byte by byte, each byte as a number from 0 to 255. When one value is the start of another, the shorter one sorts first:

<SqlLogicTest id="reference/sql/types/binary/order" />

<a id="creating-a-bitstring"></a>

## Bit strings

A `BIT` value is a string of bits of any length, and each value keeps its own length. Write it as `B'...'`, as a string of `0` and `1` digits, which may follow a `b`, or as `x` followed by hex digits, each of which gives four bits. `B` and `X` in the string mean the same:

<SqlLogicTest id="reference/sql/types/binary/bits" />

A string with any other character fails:

<SqlLogicTest id="reference/sql/types/binary/bit_error" />

`X'...'` writes a `BYTEA` value, so a bit string in hex is written as a string with `x`, such as `'x7'::BIT`.

`BIT`, `BIT VARYING` and `BITSTRING` accept a length, such as `BIT(8)`, and ignore it. A value keeps its own length, shorter or longer than the one declared:

<SqlLogicTest id="reference/sql/types/binary/bits_length" />

`VARBIT` takes no length:

<SqlLogicTest id="reference/sql/types/binary/bits_length_error" />

A bit string takes one byte for every eight bits, rounded up, plus a few bytes per value. `octet_length` counts the bytes of the bits:

<SqlLogicTest id="reference/sql/types/binary/bits_size" />

A bit string can be as large as a `BYTEA` value: up to 4 GB, which is about 34 billion bits.

This function builds a bit string of a given length:

| Function | Description |
| --- | --- |
| `bitstring(bits, length)` | Pads `bits`, a bit string or a string of `0` and `1` digits, with zeros on the left to `length` bits. A `length` shorter than `bits` fails. |

<SqlLogicTest id="reference/sql/types/binary/bitstring" />

## Convert bit strings

A cast from an integer gives as many bits as the integer type holds, such as 32 for `INTEGER` and 8 for `TINYINT`. A cast to an integer type fills the bits up to the size of the type with zeros on the left and reads them as a number of that type, so eight `1` bits are `-1` as a `TINYINT`:

<SqlLogicTest id="reference/sql/types/binary/bits_numbers" />

A bit string longer than the integer type fails:

<SqlLogicTest id="reference/sql/types/binary/bits_numbers_error" />

`REAL` and `DOUBLE` values cast to and from the 32 or 64 bits that store them:

<SqlLogicTest id="reference/sql/types/binary/bits_float" />

Casts between `BIT` and `BYTEA` take eight bits per byte. A bit string whose length isn't a multiple of eight gets zeros on the left. A cast to text gives the digits:

<SqlLogicTest id="reference/sql/types/binary/bits_bytes" />

## Sort and compare bit strings

Bit strings compare bit by bit, `0` before `1`. When one bit string is the start of another, the shorter one sorts first:

<SqlLogicTest id="reference/sql/types/binary/bits_order" />

[Bitstring functions](../functions/binary.md) covers the bitwise operators and functions such as `get_bit` and `bit_count`.
