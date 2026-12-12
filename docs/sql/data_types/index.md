---
title: Data Types
description: "All built-in SQL data types in SereneDB with their aliases. Compare the nested types such as LIST, STRUCT and MAP, and see how SERIAL columns work."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

## General-Purpose Data Types

The table below shows all the built-in general-purpose data types. The alternatives listed in the aliases column can be used to refer to these types as well, however, note that the aliases are not part of the SQL standard and hence might not be accepted by other database engines.

`SMALLSERIAL`, `SERIAL` and `BIGSERIAL`, also written `SERIAL2`, `SERIAL4` and `SERIAL8`, are not aliases: each declares the corresponding integer type, attaches a sequence to the column, makes it `NOT NULL` and defaults it to the next value of that sequence, so the column can't also declare `NULL` or a `DEFAULT`. They declare columns only, in [`CREATE TABLE`](../../reference/sql/statements/create-table.md) or [`ALTER TABLE ... ADD COLUMN`](../../reference/sql/statements/alter-table.md#add-column), and can't be used as a type anywhere else, such as in a cast. The sequence is named `⟨table⟩_⟨column⟩_seq`, with a number appended when that name is taken, and `pg_get_serial_sequence('⟨table⟩', '⟨column⟩')` returns it. It belongs to the table's owner, gets the owner's default privileges for sequences, changes owner only with the table through `ALTER TABLE ... OWNER TO`, and is dropped with the column or the table.

| Name                       | Aliases                            | Description                                                                                                |
| :------------------------- | :--------------------------------- | :--------------------------------------------------------------------------------------------------------- |
| `BIGINT`                   | `INT8`, `LONG`, `INT64`, `OID` | Signed eight-byte integer                                                                                  |
| `BIGNUM`                   | `VARINT` | Variable-length integer                                                                                    |
| `BIT`                      | `BITSTRING`                        | String of 1s and 0s                                                                                        |
| `BLOB`                     | `BYTEA`, `BINARY`, `VARBINARY`     | Variable-length binary data                                                                                |
| `BOOLEAN`                  | `BOOL`, `LOGICAL`                  | Logical Boolean (`true` / `false`)                                                                         |
| `CIDR`                     |                                    | IPv4 or IPv6 network address, see [Inet](../../reference/sql/types/inet.md#cidr)                                                   |
| `DATE`                     |                                    | Calendar date (year, month, day)                                                                           |
| `DECIMAL(prec, scale)`     | `NUMERIC(prec, scale)`, `DEC(prec, scale)` | Fixed-precision number with the given width (precision) and scale, defaults to `prec = 18` and `scale = 3` |
| `DOUBLE`                   | `FLOAT8`                           | Double precision floating-point number (8 bytes)                                                           |
| `ENUM` |  | Dictionary-encoded set of named values, declared with [`CREATE TYPE`](../../reference/sql/statements/create-type.md) |
| `FLOAT`                    | `FLOAT4`, `REAL`                   | Single precision floating-point number (4 bytes)                                                           |
| `GEOMETRY` |  | Planar geometry with an optional coordinate reference system, see [Geometry](../../reference/sql/types/geometry.md) |
| `HUGEINT`                  | `INT128` | Signed sixteen-byte integer                                                                                |
| `INET` |  | IPv4 or IPv6 host address with an optional netmask, see [Inet](../../reference/sql/types/inet.md) |
| `INTEGER`                  | `INT4`, `INT`, `SIGNED`, `INT32` | Signed four-byte integer                                                                                   |
| `INTERVAL`                 |                                    | Date / time delta                                                                                          |
| `JSON`                     |                                    | [JSON object](../../data/formats/json.md)                                               |
| `SMALLINT`                 | `INT2`, `SHORT`, `INT16` | Signed two-byte integer                                                                                    |
| `TIME`                     |                                    | Time of day (no time zone)                                                                                 |
| `TIME WITH TIME ZONE` | `TIMETZ` | Time of day with a UTC offset |
| `TIME_NS` |  | Time of day with nanosecond precision |
| `TIMESTAMP`                | `DATETIME`, `TIMESTAMP_US` | Combination of time and date                                                                               |
| `TIMESTAMP WITH TIME ZONE` | `TIMESTAMPTZ`, `TIME_STAMP` | Combination of time and date that uses the current time zone                                               |
| `TIMESTAMP_MS` |  | Timestamp with millisecond precision |
| `TIMESTAMP_NS` |  | Timestamp with nanosecond precision |
| `TIMESTAMP_S` |  | Timestamp with second precision |
| `TIMESTAMPTZ_NS` |  | Timestamp with a UTC offset and nanosecond precision |
| `TINYINT`                  | `INT1`                             | Signed one-byte integer                                                                                    |
| `TSQUERY` |  | Parsed full-text query, see [Full-Text Search Functions](../../reference/sql/functions/search/full-text.md) |
| `UBIGINT`                  | `UINT64` | Unsigned eight-byte integer                                                                                |
| `UHUGEINT`                 | `UINT128` | Unsigned sixteen-byte integer                                                                              |
| `UINTEGER`                 | `UINT32` | Unsigned four-byte integer                                                                                 |
| `USMALLINT`                | `UINT16` | Unsigned two-byte integer                                                                                  |
| `UTINYINT`                 | `UINT8` | Unsigned one-byte integer                                                                                  |
| `UUID`                     | `GUID` | [UUID data type](../../reference/sql/types/numeric.md#universally-unique-identifiers-uuids)                     |
| `VARCHAR`                  | `CHAR`, `BPCHAR`, `TEXT`, `STRING`, `NVARCHAR` | Variable-length character string                                                                           |

Implicit and explicit typecasting is possible between numerous types, see the [Casting](../../reference/sql/expressions/casting.md) page for details.

## Nested / Composite Types

SereneDB supports six nested data types: `ARRAY`, `LIST`, `MAP`, `STRUCT`, `TUPLE` and `UNION`. Each supports different use cases and has a different structure.

| Name                                         | Description                                                                                                                                                                                     | Rules when used in a column                                                                                    | Build from values         | Define in DDL/CREATE               |
| :------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------- | :------------------------ | :--------------------------------- |
| [`ARRAY`](../../sql/data_types/array.md)     | An ordered, fixed-length sequence of data values of the same type.                                                                                                                              | Each row must have the same data type within each instance of the `ARRAY` and the same number of elements.     | `[1, 2, 3]`               | `INTEGER[3]`                       |
| [`LIST`](../../sql/data_types/list.md)       | An ordered sequence of data values of the same type.                                                                                                                                            | Each row must have the same data type within each instance of the `LIST`, but can have any number of elements. | `[1, 2, 3]`               | `INTEGER[]`                        |
| [`MAP`](../../reference/sql/types/map.md)         | A dictionary of multiple named values, each key having the same type and each value having the same type. Keys and values can be any type and can be different types from one another.          | Rows may have different keys.                                                                                  | `map([1, 2], ['a', 'b'])` | `MAP(INTEGER, VARCHAR)`            |
| [`STRUCT`](../../sql/data_types/struct.md)   | A dictionary of multiple named values, where each key is a string, but the value can be a different type for each key.                                                                          | Each row must have the same keys.                                                                              | `{'i': 42, 'j': 'a'}`     | `STRUCT(i INTEGER, j VARCHAR)`     |
| [`TUPLE`](../../sql/data_types/tuple.md)     | An ordered sequence of values without names, where each value can have a different type.                                                                                                       | Each row must have the same number of values, with the same type at each position.                             | `row(1, 'a')`             | `TUPLE(INTEGER, VARCHAR)`          |
| [`UNION`](../../reference/sql/types/union.md)     | A union of multiple alternative data types, storing one of them in each value at a time. A union also contains a discriminator “tag” value to inspect and access the currently set member type. | Rows may be set to different member types of the union.                                                        | `union_value(num := 2)`   | `UNION(num INTEGER, text VARCHAR)` |
| [`VARIANT`](../../reference/sql/types/variant.md) | A semi-structured type where each value is self-contained with its own type information.                                                                                                        | Each row may hold a value of a different type.                                                                 | `42::VARIANT`             | `VARIANT`                          |

### Rules for Case Sensitivity

The keys of `MAP`s are case-sensitive, while keys of `UNION`s and `STRUCT`s are case-insensitive. For examples, see [Keys in nested values](../../reference/sql/identifiers-and-keywords.md#case-sensitivity-of-keys-in-nested-data-structures).

## Nesting

`ARRAY`, `LIST`, `MAP`, `STRUCT`, `TUPLE` and `UNION` types can be arbitrarily nested to any depth, so long as the type rules are observed.

Struct with `LIST`s:

<SqlLogicTest id="sql/data_types/index/example_001" />

`MAP` with `LIST` values:

<SqlLogicTest id="sql/data_types/index/example_002" />

A list of `STRUCT`s:

<SqlLogicTest id="sql/data_types/index/example_003" />

## Performance Implications

The choice of data types can have a strong effect on performance. Please consult the [Performance Guide](../../cookbook/performance/schema.md) for details.
