---
redirect_from:
    - /docs/compatibility/data-type-compatibility
title: Data type support
description: "Check how SereneDB supports each built-in PostgreSQL data type, with the differences in casts, output and indexing listed per type."
split: headings
sidebar_position: 2
---

# Data Type Compatibility

`pg_type` lists every built-in PostgreSQL 18 type under PostgreSQL's name and OID, so clients that look types up by name or OID find all of them. This page says which of them hold values in SereneDB.

- 🟢 Supported: values behave as in PostgreSQL
- 🟡 Supported, with the differences described in Details
- 🔴 Not supported: the type is in `pg_type` and its name resolves (`'point'::regtype`, `format_type(600, NULL)`), but no value, cast or column can use it

The array type of each type, `<type>[]` or, by its name in the catalog, `_<type>`, has the same support as the type, and the column shorthands `smallserial`, `serial` and `bigserial` work as in PostgreSQL. An array type has a fixed number of dimensions, where a PostgreSQL array type takes any: `int4[]` holds one-dimensional arrays and `int4[][]` two-dimensional ones, so `'{{1,2},{3,4}}'::int4[]`, or a two-dimensional array a client sends for an `int4[]` parameter, is an error. A call of a type's name with one argument, such as `int4('42')` or `text(123)`, is not a cast and fails: write `CAST('42' AS int4)` or `'42'::int4`. These calls work:

- `date`, `interval` and `macaddr` return the value, as in `date('2020-01-01')`.
- `json` returns the value without its whitespace, which the cast keeps: `json('{"a":   1 }')` is `{"a":1}`.
- `macaddr8` takes an address of six bytes. One of eight bytes fails with `invalid input syntax for type macaddr`, so write a cast for it.
- `timestamptz` takes a `timestamp` or a `date`, as in `timestamptz(DATE '2020-01-01')`, and fails for a string.
- `timestamp` works the same way when its name is quoted or qualified, as in `"timestamp"(DATE '2020-01-01')` or `pg_catalog.timestamp(DATE '2020-01-01')`. A bare `timestamp(...)` is a syntax error.

Pseudo-types such as `anyelement`, `record` and `trigger` are listed for function signatures and, as in PostgreSQL, hold no values. Besides these types, SereneDB has types of its own, such as [`VARIANT`](../sql/types/variant.md), [`MAP`](../sql/types/map.md) and [`UNION`](../sql/types/union.md).

Values of `money`, `xml`, the geometric types and the range types cast to `json`, where PostgreSQL refuses the cast, and `to_json`, `json_build_object` and `COPY ... (FORMAT JSON)` write them in the form the cast gives: an amount as a number, such as `12.34`, an `xml` value as a string, a geometric value or a range as an object of its fields, such as `{"x":1.0,"y":2.0}` for `point '(1,2)'`, and a multirange as an array of such objects. PostgreSQL's `to_json` writes the text form of a `money`, geometric or range value instead, such as `"$12.34"` or `"(1,2)"`.

These types also cast to and from the types their values are stored in, where PostgreSQL refuses the cast, and functions of those types take them: `money` is a `numeric(19,2)`, `xml` a `text`, and a geometric value or a range a record of its fields. So `1.5::float8::money` is `$1.50`, `'1'::money::float8` is `1`, `abs('1'::money)` is `1`, `1::xml` is `1` and `'[1,5)'::int4range::int8range` is `[1,5)`. A record, row, list, `json` or `variant` value cast to a geometric, range or multirange type is checked as the type's text input is: `{'a': 0, 'b': 0, 'c': 1}::line` fails as `'{0,0,1}'::line` does, a range comes out canonical and a multirange sorted and merged.

The coordinates of the geometric types print as `float8` values do, so `point(1e15, 0.0001)` is `(1000000000000000,1e-04)` where PostgreSQL prints `(1e+15,0.0001)`.

## Data Types

| Type                         | Support State | Details |
|------------------------------|---------------|---------|
| aclitem                      | 🟢            |         |
| bit                          | 🟡            | A length is not enforced: `'1011'::bit(3)` stays `1011`. |
| bool                         | 🟢            | `boolean` |
| box                          | 🟡            | The comparison operators such as `=` and `<` compare the corners one by one, where PostgreSQL compares areas, so `box '(1,1),(0,0)' = box '(2,2),(1,1)'` is false. `ORDER BY`, `DISTINCT` and `GROUP BY` use the same comparison, where PostgreSQL refuses them. A column of this type cannot be indexed. |
| bpchar                       | 🟡            | `character(n)`: trailing blanks count in comparisons and in `length()`, so `'a '::char(2) = 'a'::char(2)` is false. |
| bytea                        | 🟢            |         |
| char                         | 🟡            | Text input keeps the first byte or a `\ooo` escape, and the casts to and from `integer` take a byte's value, as in PostgreSQL. Values sort by their text, so the bytes `\200` to `\377` sort before letters, where PostgreSQL sorts by byte; a cast from another type, such as `65::bigint::"char"`, keeps the whole text, where PostgreSQL refuses the cast. |
| cid                          | 🟢            |         |
| cidr                         | 🟡            | A column of this type cannot be a `PRIMARY KEY` or `UNIQUE` column, and only an [inverted index](../../search/index.md) indexes it. `min` and `max` of a `cidr` column return `cidr`, where PostgreSQL returns `inet`. Parquet files hold a value as text, such as `10.0.0.0/8`. |
| circle                       | 🟡            | The comparison operators such as `=` and `<` compare the center and then the radius, where PostgreSQL compares areas, so `circle '<(0,0),1>' = circle '<(5,5),1>'` is false. `ORDER BY`, `DISTINCT` and `GROUP BY` use the same comparison, where PostgreSQL refuses them. A column of this type cannot be indexed. |
| date                         | 🟡            | A date before year 1 is read in both forms, `'0044-03-15 BC'` and `'0044-03-15 (BC)'`. A result column shows PostgreSQL's form, `0044-03-15 BC`; a cast to `text` gives `0044-03-15 (BC)`. |
| datemultirange               | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| daterange                    | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| float4                       | 🟡            | `real`: a value out of range becomes `Infinity` or `0` instead of an error, so `'1e40'::float4` is `Infinity`. A whole number prints without an exponent, so `1000000::float4` is `1000000` where PostgreSQL prints `1e+06`. |
| float8                       | 🟡            | `double precision`: a value out of range becomes `Infinity` or `0` instead of an error, so `'1e400'::float8` and `1e308::float8 * 10` are `Infinity`. Hexadecimal input such as `'0x10'::float8` is not accepted. A whole number prints without an exponent, so `1e15::float8` is `1000000000000000` where PostgreSQL prints `1e+15`; other values print in their shortest form, so `0.0001::float8` is `1e-04`. |
| gtsvector                    | 🔴            |         |
| inet                         | 🟡            | A column of this type cannot be a `PRIMARY KEY` or `UNIQUE` column, and only an [inverted index](../../search/index.md) indexes it. `concat`, `format` and `array_to_string` print an address with its netmask, as a cast to `text` does (`10.0.0.1/32`), where PostgreSQL prints `10.0.0.1`. Parquet files hold a value as text, such as `10.1.2.3/8`. |
| int2                         | 🟢            | `smallint` |
| int2vector                   | 🟢            |         |
| int4                         | 🟢            | `integer` |
| int4multirange               | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| int4range                    | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| int8                         | 🟢            | `bigint` |
| int8multirange               | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| int8range                    | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| interval                     | 🟡            | Field restrictions and a precision are ignored: `'1 year 2 mons'::interval year` keeps the months, and `interval(2)` keeps six fractional digits. |
| json                         | 🟡            | A `json` value can hold trailing commas, such as `'[1,]'`, and `NaN` and `Infinity` as numbers, which PostgreSQL refuses as input. The `json` operators and functions read such values too: `NaN` and `Infinity` are numbers, and a trailing comma ends its array or object. |
| jsonb                        | 🟡            | A `jsonb` value is a `json` value: it keeps its text as written, where PostgreSQL normalizes key order, duplicate keys and whitespace, and the operators and functions on it, `to_jsonb` included, return `json`. |
| jsonpath                     | 🔴            |         |
| line                         | 🟡            | `=` compares the coefficients, where PostgreSQL tests for the same line, so `line '{1,-1,0}' = line '{2,-2,0}'` is false. The other comparison operators, `ORDER BY`, `DISTINCT` and `GROUP BY` compare the coefficients one by one, where PostgreSQL refuses them. A column of this type cannot be indexed. |
| lseg                         | 🟡            | The comparison operators `<`, `<=`, `>` and `>=` compare the end points one by one, where PostgreSQL compares lengths. `ORDER BY`, `DISTINCT` and `GROUP BY` use the same comparison, where PostgreSQL refuses them. A column of this type cannot be indexed. |
| macaddr                      | 🟢            |         |
| macaddr8                     | 🟢            |         |
| money                        | 🟡            | Values read and print in the `C` locale's format, such as `$1,234.56`: there is no `lc_monetary` setting. A number compared or combined with `money`, as in `m = 5` or `COALESCE(m, 0)`, is read as an amount, where PostgreSQL raises an error. Parquet and Arrow files hold an amount as a decimal number of dollars, such as `12.34`. |
| name                         | 🟡            | A value is not cut to 63 bytes: `length(repeat('x', 70)::name)` is `70`. |
| numeric                      | 🟡            | Without a precision, `numeric` holds up to 28 integer and 10 fractional digits, rounds further fractional digits and prints all ten, so `1.5::numeric` is `1.5000000000`. The precision is at most 38, and `NaN` is not supported. |
| nummultirange                | 🟡            | Bounds round to three fractional digits, as for `numrange`. A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| numrange                     | 🟡            | Bounds round to three fractional digits: `numrange(1.25, 2.5)` is `[1.250,2.500)`. A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| oid                          | 🟡            | Text input reads as a `bigint`: `'010'::oid` is `10`, where PostgreSQL reads octal and gives `8`, `'-1'::oid` stays `-1`, where PostgreSQL gives `4294967295`, and a value above `4294967295` is accepted. A number given for a `reg*` type reads as PostgreSQL reads it, so `'023'::regtype` is octal, but a value above `4294967295` is accepted there too. |
| oidvector                    | 🟡            | Elements read as `oid` text does. |
| path                         | 🟡            | The comparison operators such as `=` and `<` compare whether the path is closed and then its points, where PostgreSQL compares the numbers of points, so `path '((0,0),(1,1))' = path '[(5,5),(6,6)]'` is false. `ORDER BY`, `DISTINCT` and `GROUP BY` use the same comparison, where PostgreSQL refuses them. A column of this type cannot be indexed. |
| pg_brin_bloom_summary        | 🔴            |         |
| pg_brin_minmax_multi_summary | 🔴            |         |
| pg_dependencies              | 🟡            | Text input is accepted, which PostgreSQL refuses. There are no extended statistics, so no catalog holds a value. |
| pg_lsn                       | 🟡            | Adding or subtracting a `numeric` gives a `numeric`; an integer gives a `pg_lsn`. |
| pg_mcv_list                  | 🟡            | Text input is accepted, which PostgreSQL refuses. There are no extended statistics, so no catalog holds a value. |
| pg_ndistinct                 | 🟡            | Text input is accepted, which PostgreSQL refuses. There are no extended statistics, so no catalog holds a value. |
| pg_node_tree                 | 🟡            | Text input is accepted, which PostgreSQL refuses. |
| pg_snapshot                  | 🔴            |         |
| point                        | 🟡            | The comparison operators such as `=` and `<`, `ORDER BY`, `DISTINCT` and `GROUP BY` compare `x` and then `y`, where PostgreSQL refuses them: `~=` tests for the same point. A column of this type cannot be indexed. |
| polygon                      | 🟡            | The comparison operators such as `=` and `<`, `ORDER BY`, `DISTINCT` and `GROUP BY` compare the points one by one, where PostgreSQL refuses them: `~=` tests for the same polygon. A column of this type cannot be indexed. |
| refcursor                    | 🟡            | Values compare and sort like text, which PostgreSQL refuses. |
| regclass                     | 🟢            |         |
| regcollation                 | 🟢            |         |
| regconfig                    | 🟡            | Only numeric input and output: there is no text search configuration catalog. |
| regdictionary                | 🟡            | Names SereneDB's text search dictionaries; PostgreSQL's built-in `simple` does not exist. |
| regnamespace                 | 🟢            |         |
| regoper                      | 🟡            | Only numeric input and output: there is no operator catalog. |
| regoperator                  | 🟡            | Only numeric input and output: there is no operator catalog. |
| regproc                      | 🟢            |         |
| regprocedure                 | 🟢            |         |
| regrole                      | 🟢            |         |
| regtype                      | 🟢            |         |
| text                         | 🟢            |         |
| tid                          | 🟢            |         |
| time                         | 🟡            | A precision is ignored: `time(2)` keeps six fractional digits. |
| timestamp                    | 🟡            | A precision keeps milliseconds or microseconds: `timestamp(2)` keeps three fractional digits. A cast to `text` before year 1 gives `0044-03-15 (BC) 12:00:00`, where PostgreSQL gives `0044-03-15 12:00:00 BC`. |
| timestamptz                  | 🟡            | A precision is ignored: `timestamptz(2)` keeps six fractional digits. A cast to `text` before year 1 gives `0044-03-15 (BC) 12:00:00+00`, where PostgreSQL gives `0044-03-15 12:00:00+00 BC`. |
| timetz                       | 🟡            | A precision is ignored: `timetz(2)` keeps six fractional digits. |
| tsmultirange                 | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| tsquery                      | 🟡            | SereneDB's own [`TSQUERY`](../sql/types/tsquery.md), a query for inverted-index search, not PostgreSQL's. |
| tsrange                      | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| tstzmultirange               | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| tstzrange                    | 🟡            | A column of this type cannot be indexed, nor be a `PRIMARY KEY` or `UNIQUE` column. |
| tsvector                     | 🔴            |         |
| txid_snapshot                | 🔴            |         |
| uuid                         | 🟢            |         |
| varbit                       | 🟡            | A length is not enforced: `'1011'::varbit(3)` stays `1011`. |
| varchar                      | 🟡            | A length is not enforced: `'abc'::varchar(2)` stays `abc`. |
| xid                          | 🟢            |         |
| xid8                         | 🟢            |         |
| xml                          | 🟡            | The SQL/XML expressions `XMLPARSE`, `XMLSERIALIZE`, `XMLELEMENT`, `XMLFOREST`, `XMLPI`, `XMLROOT`, `XMLEXISTS` and `XMLTABLE` are not supported, nor are `SET XML OPTION` (use `SET xmloption`) and the functions that map tables and queries to XML, such as `table_to_xml`. Values compare, sort and group as text, and text functions such as `length()` take them, where PostgreSQL raises an error. |
