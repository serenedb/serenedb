---
redirect_from:
    - /docs/sql/functions/bitstring
    - /docs/sql/functions/blob
title: Binary and bit string functions
description: Combine and shift BITSTRING values, read or set single bits, aggregate bits over rows, and encode, hash, trim or slice BLOB values.
sidebar_position: 13
split: headings
---

import DocCallout from "@site/src/components/DocCallout";
import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->

This page covers the operators and functions for [`BITSTRING` and `BLOB` values](../types/binary.md).

The bitwise operators AND, OR and XOR take two bit strings of the same length, and fail with an error such as `Cannot AND bit strings of different sizes` otherwise. A shift keeps the length of the bit string: bits pushed out at one end are lost, and zeros come in at the other. A negative count shifts the other way: `B'1010' << -1` is `B'1010' >> 1`.

## Bitstring Operators

These operators work on `BIT` values.

<!-- markdownlint-disable MD056 -->

| Operator | Description         | Example                                   |             Result |
| :------- | :------------------ | :---------------------------------------- | -----------------: |
| `&`      | Bitwise AND         | `'1100'::BITSTRING & '1010'::BITSTRING`   |             `1000` |
| <code>&#124;</code> | Bitwise OR | <code>'1100'::BITSTRING &#124; '1010'::BITSTRING</code> | `1110` |
| `xor`    | Bitwise XOR         | `xor('1100'::BITSTRING, '1010'::BITSTRING)` |           `0110` |
| `#`      | Bitwise XOR         | `'1100'::BITSTRING # '1010'::BITSTRING`   |             `0110` |
| `~`      | Bitwise NOT         | `~('1100'::BITSTRING)`                    |             `0011` |
| `<<`     | Bitwise shift left  | `'100111'::BITSTRING << 2`                |           `011100` |
| `>>`     | Bitwise shift right | `'100111'::BITSTRING >> 2`                |           `001001` |
| <code>&#124;&#124;</code> | Concatenation | <code>'10'::BITSTRING &#124;&#124; '01'::BITSTRING</code> | `1001` |

<!-- markdownlint-enable MD056 -->

## Bitstring Functions

These scalar functions work on `BIT` values. Bit positions count from the left.

| Name                                                                        | Description                                                                                                                              |
| :-------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------- |
| [`bit_count(bitstring)`](#bit_countbitstring)                               | Counts the bits set to 1. |
| [`bit_length(bitstring)`](#bit_lengthbitstring)                             | Counts all bits. |
| [`bit_position(substring, bitstring)`](#bit_positionsubstring-bitstring)    | Finds where `substring` first appears in `bitstring`, counting from 1, or returns 0. |
| [`bitstring(bitstring, length)`](#bitstringbitstring-length)                | Pads `bitstring` with zeros on the left up to `length` bits. |
| [`get_bit(bitstring, index)`](#get_bitbitstring-index)                      | Reads the bit at `index`, counting from 0. |
| [`hamming_distance(bitstring1, bitstring2[, max])`](text.md#named-edit-distances) | Counts the positions where the bits differ. |
| [`jaccard_similarity(bitstring1, bitstring2[, min])`](text.md#other-measures) | Divides the number of bits set in both by the number of bits set in either. |
| [`length(bitstring)`](#lengthbitstring)                                     | Alias for `bit_length`. |
| [`octet_length(bitstring)`](#octet_lengthbitstring)                         | Counts the bytes needed to hold the bits. |
| [`overlay(bitstring placing replacement from start[ for count])`](#overlaybitstring-placing-replacement-from-start-for-count) | Replaces `count` bits from position `start`, counting from 1, with `replacement`. |
| [`position(substring in bitstring)`](#positionsubstring-in-bitstring)       | The same as `bit_position(substring, bitstring)`. |
| [`set_bit(bitstring, index, new_value)`](#set_bitbitstring-index-new_value) | Returns a copy of `bitstring` with the bit at `index`, counting from 0, set to `new_value`. |
| [`substring(bitstring from start[ for count])`](#substringbitstring-from-start-for-count) | Takes `count` bits from position `start`, counting from 1. |

#### `bit_count(bitstring)`

Counts the bits of `bitstring` that are set to 1.

<SqlLogicTest id="reference/sql/functions/binary/bit_count" />

#### `bit_length(bitstring)`

Counts all bits of `bitstring`, zeros and ones alike.

<SqlLogicTest id="reference/sql/functions/binary/bit_length" />

#### `bit_position(substring, bitstring)`

Returns the position where `substring` first appears in `bitstring`. The leftmost bit is position 1. When `substring` doesn't appear, the result is 0.

<SqlLogicTest id="reference/sql/functions/binary/bit_position" />

#### `bitstring(bitstring, length)`

Returns `bitstring` padded with zeros on the left until it is `length` bits long. A `length` shorter than the input fails with `Length must be equal or larger than input string`.

<SqlLogicTest id="reference/sql/functions/binary/bitstring" />

#### `get_bit(bitstring, index)`

Returns the bit at position `index`, where the leftmost bit is position 0. An `index` past the last bit fails with an error.

<SqlLogicTest id="reference/sql/functions/binary/get_bit" />

#### `length(bitstring)`

Alias for `bit_length`.

<SqlLogicTest id="reference/sql/functions/binary/length" />

#### `octet_length(bitstring)`

Returns the number of bytes that `bitstring` takes: its bit count divided by 8, rounded up.

<SqlLogicTest id="reference/sql/functions/binary/octet_length" />

#### `overlay(bitstring placing replacement from start[ for count])`

Returns `bitstring` with `count` bits from position `start` on replaced by `replacement`, whose length can differ. The leftmost bit is position 1. Without `count`, as many bits are replaced as `replacement` has.

<SqlLogicTest id="reference/sql/functions/binary/overlay" />

#### `position(substring in bitstring)`

The same as [`bit_position(substring, bitstring)`](#bit_positionsubstring-bitstring), as PostgreSQL spells it.

<SqlLogicTest id="reference/sql/functions/binary/position" />

#### `set_bit(bitstring, index, new_value)`

Returns a copy of `bitstring` in which the bit at position `index` is `new_value`. The leftmost bit is position 0, and `new_value` must be 0 or 1.

<SqlLogicTest id="reference/sql/functions/binary/set_bit" />

#### `substring(bitstring from start[ for count])`

Returns the `count` bits of `bitstring` from position `start` on, or all bits from there without `count`. The leftmost bit is position 1. Positions outside of `bitstring` add nothing to the result, and a negative `count` fails with `negative substring length not allowed`. `substring(bitstring, start, count)` is the same.

<SqlLogicTest id="reference/sql/functions/binary/substring" />

## Bitstring Aggregate Functions

These aggregate functions combine `BIT` values or integers over a group of rows.

| Name                                                        | Description                                                                                                                                                                     |
| :---------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`bit_and(arg)`](#bit_andarg)                               | ANDs together every bit string of the group. |
| [`bit_or(arg)`](#bit_orarg)                                 | ORs together every bit string of the group. |
| [`bit_xor(arg)`](#bit_xorarg)                               | XORs together every bit string of the group. |
| [`bitstring_agg(arg)`](#bitstring_aggarg)                   | Builds a bit string with one bit set for each distinct integer in `arg`. |
| [`bitstring_agg(arg, min, max)`](#bitstring_aggarg-min-max) | Builds the same bit string over the range from `min` to `max`. A value outside that range fails the query. |

The examples below use a table `bits` with a `BITSTRING` column `A` holding `10101`, `11001` and `00110`, and a table `nums` with an `INTEGER` column `A` holding `1`, `3`, `5` and `8`.

<SqlLogicTest id="reference/sql/functions/binary/setup" />

#### `bit_and(arg)`

Returns the bitwise AND of all bit strings in `arg`.

<SqlLogicTest id="reference/sql/functions/binary/bit_and" />

#### `bit_or(arg)`

Returns the bitwise OR of all bit strings in `arg`.

<SqlLogicTest id="reference/sql/functions/binary/bit_or" />

#### `bit_xor(arg)`

Returns the bitwise XOR of all bit strings in `arg`.

<SqlLogicTest id="reference/sql/functions/binary/bit_xor" />

#### `bitstring_agg(arg)`

Takes an integer of any type and returns a bit string with one bit for each value in a range: a bit is 1 when that value occurs in `arg`. The leftmost bit stands for the smallest value of the range and the rightmost bit for the largest.

Without `min` and `max`, the range comes from the statistics of the column: from the smallest to the largest value stored in it. A `WHERE` condition that bounds the same column narrows the range to that bound, even when no row reaches it: with the values 1, 3, 5 and 8, `WHERE a < 5` gives the range 1 to 5. Other conditions keep the whole range, even when they leave rows out, such as `WHERE a IN (1, 3)` or a condition on another column. When the range of `arg` isn't known, as for a `VALUES` list or a table function, the call fails with `Could not retrieve required statistics` and asks for `min` and `max`.

<SqlLogicTest id="reference/sql/functions/binary/bitstring_agg" />

<DocCallout type="tip">
`bit_count(bitstring_agg(...))` counts distinct values, so it can stand in for `count(DISTINCT ...)`. It may be faster when the values are few and close together.
</DocCallout>

#### `bitstring_agg(arg, min, max)`

Works like `bitstring_agg(arg)` over the range from `min` to `max`. A value of `arg` outside that range fails the query with an error such as `Value 7 is outside of provided min and max range (1 <-> 5)`.

<SqlLogicTest id="reference/sql/functions/binary/bitstring_agg_min_max" />

## Blob Functions

These operators and functions work on `BLOB` values. The [text similarity functions](text.md#text-similarity-functions) also take two `BLOB` values and compare their bytes.

<!-- markdownlint-disable MD056 -->

| Function                                           | Description                                                                                                                                                                                                                             |
| :------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| <a href="#arg1--arg2"><code>arg1 &#124;&#124; arg2</code></a> | Concatenates two strings, lists, blobs or bit strings. A `NULL` string, blob or bit string makes the result `NULL`; a `NULL` list counts as an empty one, so a list result is `NULL` only when every input is `NULL`. See also [`concat(arg1, arg2, ...)`](text.md#concatvalue-) and [`list_concat(list1, list2, ...)`](./lists-and-arrays.md#list_concatlist_1--list_n). |
| [`base64(blob)`](#to_base64blob)                   | Alias for `to_base64`.                                                                                                                                                                                                                  |
| [`bit_count(blob)`](#bit_countblob)                | Counts the bits set to 1. |
| [`bit_length(blob)`](#bit_lengthblob)              | Number of bits in `blob`. |
| [`btrim(blob, bytes)`](#btrimblob-bytes)           | Removes the bytes that occur in `bytes` from both ends of `blob`. |
| [`decode(blob[, on_error])`](#decodeblob-on_error) | Converts `blob` to `VARCHAR`. The optional `on_error` parameter controls handling of invalid UTF-8: `'strict'` (default, throws error), `'replace'` (replaces invalid characters with `?`), or `'ignore'` (removes invalid characters). |
| [`encode(string)`](#encodestring)                  | Converts the `string` to `BLOB`. Converts UTF-8 characters into literal encoding.                                                                                                                                                       |
| [`from_base64(string)`](#from_base64string)        | Converts a base64 encoded `string` to a character string (`BLOB`).                                                                                                                                                                      |
| [`from_binary(value)`](#unbinvalue)                | Alias for `unbin`.                                                                                                                                                                                                                      |
| [`from_hex(value)`](#unhexvalue)                   | Alias for `unhex`.                                                                                                                                                                                                                      |
| [`hex(blob)`](#hexblob)                            | Converts `blob` to `VARCHAR` using hexadecimal encoding.                                                                                                                                                                                |
| [`length(blob)`](#octet_lengthblob)                | Alias for `octet_length`.                                                                                                                                                                                                               |
| [`ltrim(blob, bytes)`](#btrimblob-bytes)           | Removes the bytes that occur in `bytes` from the start of `blob`. |
| [`md5(blob)`](#md5blob)                            | Returns the MD5 hash of the `blob` as a `VARCHAR`.                                                                                                                                                                                      |
| [`md5_number(blob)`](#md5_numberblob)              | Returns the MD5 hash of the `blob` as a `UHUGEINT`.                                                                                                                                                                                     |
| [`octet_length(blob)`](#octet_lengthblob)          | Number of bytes in `blob`.                                                                                                                                                                                                              |
| [`overlay(blob PLACING replacement FROM start [FOR count])`](#overlayblob-placing-replacement-from-start-for-count) | Replaces `count` bytes of `blob`, from byte `start` on, with `replacement`. |
| [`position(search IN blob)`](#positionsearch-in-blob) | Returns the byte position of the first occurrence of `search` in `blob`, counting from 1, or 0 if no match is found. |
| [`read_blob(source)`](#read_blobsource)            | A table function that returns a row for each file of `source` (a filename, a list of filenames, or a glob pattern), with its content as a `BLOB`. See the [`read_blob` guide](../../../data/index.md#read_blob) for more details. |
| [`repeat(blob, count)`](#repeatblob-count)         | Repeats the `blob` `count` number of times.                                                                                                                                                                                             |
| [`reverse(blob)`](#reverseblob)                    | Reverses the order of the bytes of `blob`. |
| [`rtrim(blob, bytes)`](#btrimblob-bytes)           | Removes the bytes that occur in `bytes` from the end of `blob`. |
| [`sha1(blob)`](#sha1blob)                          | Returns a `VARCHAR` with the SHA-1 hash of the `blob`.                                                                                                                                                                                  |
| [`sha256(blob)`](#sha256blob)                      | Returns the SHA-256 hash of the `blob` as a `BLOB`.                                                                                                                                                                                     |
| [`substr(blob, start[, length])`](#substringblob-start-length) | Alias for `substring`. |
| [`substring(blob, start[, length])`](#substringblob-start-length) | Extracts `length` bytes of `blob` from byte `start` on, or every byte from `start` to the end. |
| [`to_base64(blob)`](#to_base64blob)                | Converts a `blob` to a base64 encoded string.                                                                                                                                                                                           |
| [`to_hex(blob)`](#hexblob)                         | Alias for `hex`.                                                                                                                                                                                                                        |
| [`trim(blob, bytes)`](#btrimblob-bytes)            | Alias for `btrim`. |
| [`unbin(value)`](#unbinvalue)                      | Converts a `value` from binary representation to a blob.                                                                                                                                                                                |
| [`unhex(value)`](#unhexvalue)                      | Converts a `value` from hexadecimal representation to a blob.                                                                                                                                                                           |

<!-- markdownlint-enable MD056 -->

#### `arg1 || arg2`

Concatenates two strings, lists, blobs or bit strings. A `NULL` string, blob or bit string makes the result `NULL`; a `NULL` list counts as an empty one, so a list result is `NULL` only when every input is `NULL`. See also [`concat(arg1, arg2, ...)`](text.md#concatvalue-) and [`list_concat(list1, list2, ...)`](./lists-and-arrays.md#list_concatlist_1--list_n).

<SqlLogicTest id="reference/sql/functions/binary/string_concat_op" />

#### `bit_count(blob)`

Counts the bits of `blob` that are set to 1.

<SqlLogicTest id="reference/sql/functions/binary/blob_bit_count" />

#### `bit_length(blob)`

Number of bits in `blob`: eight times its number of bytes.

<SqlLogicTest id="reference/sql/functions/binary/blob_bit_length" />

#### `btrim(blob, bytes)`

Removes the bytes that occur in `bytes` from both ends of `blob`. `ltrim` removes them from the start only, `rtrim` from the end only, and `trim([LEADING | TRAILING | BOTH] bytes FROM blob)` from the ends it names, both by default.

<SqlLogicTest id="reference/sql/functions/binary/trim" />

#### `decode(blob[, on_error])`

Converts `blob` to `VARCHAR`. The optional `on_error` parameter controls handling of invalid UTF-8: `'strict'` (default, throws error), `'replace'` (replaces invalid characters with `?`), or `'ignore'` (removes invalid characters).

<SqlLogicTest id="reference/sql/functions/binary/decode" />

#### `encode(string)`

Converts the `string` to `BLOB`. Converts UTF-8 characters into literal encoding.

<SqlLogicTest id="reference/sql/functions/binary/encode" />

#### `from_base64(string)`

Converts a base64 encoded `string` to a character string (`BLOB`).

<SqlLogicTest id="reference/sql/functions/binary/from_base64" />

#### `hex(blob)`

Converts `blob` to `VARCHAR` using hexadecimal encoding. Alias: `to_hex`.

<SqlLogicTest id="reference/sql/functions/binary/hex" />

#### `md5(blob)`

Returns the MD5 hash of the `blob` as a `VARCHAR`.

<SqlLogicTest id="reference/sql/functions/binary/md5" />

#### `md5_number(blob)`

Returns the MD5 hash of the `blob` as a `UHUGEINT`.

<SqlLogicTest id="reference/sql/functions/binary/md5_number" />

#### `octet_length(blob)`

Number of bytes in `blob`.

<SqlLogicTest id="reference/sql/functions/binary/blob_octet_length" />

#### `overlay(blob PLACING replacement FROM start [FOR count])`

Replaces `count` bytes of `blob`, starting at byte `start` (counting from 1), with `replacement`. Without `count`, it replaces as many bytes as `replacement` has; a `count` of 0 inserts `replacement`. A `start` below 1 fails with `negative substring length not allowed`.

<SqlLogicTest id="reference/sql/functions/binary/overlay" />

#### `position(search IN blob)`

Returns the byte position of the first occurrence of `search` in `blob`, counting from 1. Returns 0 if no match is found.

<SqlLogicTest id="reference/sql/functions/binary/position" />

#### `read_blob(source)`

A table function that returns the content from `source` (a filename, a list of filenames, or a glob pattern); query it with `FROM`. It yields `filename`, `content`, `size` and `last_modified` columns, with `content` as a `BLOB`. See the [`read_blob` guide](../../../data/index.md#read_blob) for more details.

<SqlLogicTest id="reference/sql/functions/binary/read_blob" />

#### `repeat(blob, count)`

Repeats the `blob` `count` number of times.

<SqlLogicTest id="reference/sql/functions/binary/repeat" />

#### `reverse(blob)`

Reverses the order of the bytes of `blob`.

<SqlLogicTest id="reference/sql/functions/binary/reverse" />

#### `sha1(blob)`

Returns a `VARCHAR` with the SHA-1 hash of the `blob`.

<SqlLogicTest id="reference/sql/functions/binary/sha1" />

#### `sha256(blob)`

Returns the SHA-256 hash of the `blob` as a `BLOB` of 32 bytes, as PostgreSQL does; `encode(sha256(blob), 'hex')` writes it as text. For a `VARCHAR`, [`sha256`](text.md#sha256value) returns the hash as hexadecimal text.

<SqlLogicTest id="reference/sql/functions/binary/sha256" />

#### `substring(blob, start[, length])`

Extracts `length` bytes of `blob` starting at byte `start`, counting from 1, or every byte from `start` to the end when `length` is omitted. Also written `substring(blob FROM start [FOR length])`; `substr` is an alias. Positions before the first byte count toward `length`, so `substring(blob FROM 0 FOR 2)` returns one byte, and a `start` past the end returns an empty `BLOB`. A negative `length` fails with `negative substring length not allowed`.

<SqlLogicTest id="reference/sql/functions/binary/substring" />

#### `to_base64(blob)`

Converts a `blob` to a base64 encoded string. Alias: `base64`.

<SqlLogicTest id="reference/sql/functions/binary/to_base64" />

#### `unbin(value)`

Converts a `value` from binary representation to a blob. Alias: `from_binary`.

<SqlLogicTest id="reference/sql/functions/binary/unbin" />

#### `unhex(value)`

Converts a `value` from hexadecimal representation to a blob. Alias: `from_hex`.

<SqlLogicTest id="reference/sql/functions/binary/unhex" />
