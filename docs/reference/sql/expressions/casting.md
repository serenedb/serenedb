---
redirect_from:
    - /docs/sql/expressions/cast
    - /docs/sql/data_types/typecasting
title: "SQL type casting: CAST, ::, TRY_CAST"
sidebar_label: Casting
description: "Convert a value to another type with CAST(value AS type) or value::type; TRY_CAST returns NULL instead of an error. Implicit casts listed."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import RailroadDiagram from "@site/src/components/RailroadDiagram";
import CastSyntax from "./cast_diagram.js";

A cast converts a value to another data type. Write it as `CAST(value AS type)` or as `value::type`. `TRY_CAST(value AS type)` works like `CAST`, but returns `NULL` when the value doesn't convert:

<SqlLogicTest id="reference/sql/expressions/casting/cast" />

SereneDB also casts values on its own where an expression needs another type, as described in [Implicit casts](#implicit-casting).

## Cast to a date or timestamp

Text in the form `YYYY-MM-DD` casts to `DATE`, and text with a time of day after the date casts to `TIMESTAMP`. A `TIMESTAMP` cast to `DATE` keeps only the day:

<SqlLogicTest id="reference/sql/expressions/casting/to_date" />

To count rows per day, cast a timestamp column to `DATE` and group by the result:

<SqlLogicTest id="reference/sql/expressions/casting/to_date_group" />

Text in another format, such as `03/15/2024`, fails the cast, and so does a day that doesn't exist. `TRY_CAST` returns `NULL` for both, and [`to_date`](../functions/date-formatting.md#to_datetext-format) reads the other format with a format string:

<SqlLogicTest id="reference/sql/expressions/casting/to_date_error" />

[Text to dates and times](#text-to-dates-and-times) lists the forms of text that a cast accepts.

## Cast to text

Every value casts to `TEXT`. `VARCHAR` is another name for the same type, so `CAST(x AS VARCHAR)` gives the same result:

<SqlLogicTest id="reference/sql/expressions/casting/to_text_basic" />

A cast to `TEXT` doesn't fail, so it needs no `TRY_CAST`. `||` joins a number or a date to text without a cast, but a text function such as `length` doesn't take a number: without the cast, the query fails:

<SqlLogicTest id="reference/sql/expressions/casting/to_text_functions" />

[To TEXT](#to-text) gives the text form of each type.

## Cast to an integer or decimal

Text that holds a number casts to an integer type or to `DECIMAL(precision, scale)`. A fraction cast to an integer type rounds to the nearest whole number. To drop the fraction instead, apply `trunc` first:

<SqlLogicTest id="reference/sql/expressions/casting/to_number" />

To add up amounts stored as text, cast them to `DECIMAL` in the aggregate:

<SqlLogicTest id="reference/sql/expressions/casting/to_number_sum" />

The cast fails for text that isn't a number and for a value out of the target type's range. `TRY_CAST` returns `NULL` for both. Spaces around a number don't make a cast fail:

<SqlLogicTest id="reference/sql/expressions/casting/to_number_error" />

[Numbers](#numbers) gives the rounding rules, and [Text to numbers](#text-to-numbers) the forms of text that a cast accepts.

## Cast syntax {#explicit-casting}

<RailroadDiagram source={CastSyntax} production="rrdiagram" />

A cast has one of these forms:

- `CAST(value AS type)`, the form of standard SQL
- `value::type`, a shorter form, as in PostgreSQL
- `TRY_CAST(value AS type)`, which returns `NULL` where the other forms fail
- `type 'text'`, a type name before a string constant, which converts the constant
- `type(value)`, for a built-in type whose name is one plain word, such as `int4('42')` or `float8(price)`. A function of the same name comes first when it takes the value, but a quoted string without a type is always cast, as in `box('(1,1),(0,0)')`

`type` is a [data type](../types/index.md) with its parameters, such as `INTEGER`, `DECIMAL(10, 2)` or `TEXT[]`. When the conversion succeeds, `CAST`, `::` and `TRY_CAST` give the same value:

<SqlLogicTest id="reference/sql/expressions/casting/forms" />

The `type 'text'` form is the usual way to write a date, a timestamp or an interval:

<SqlLogicTest id="reference/sql/expressions/casting/typed_literals" />

`::` applies to the value just before it, ahead of any other operator. To cast the result of an expression, put the expression in parentheses:

<SqlLogicTest id="reference/sql/expressions/casting/parentheses" />

`NULL` casts to every type and stays `NULL`.

## TRY_CAST

`TRY_CAST` returns `NULL` for each value that `CAST` rejects, such as text that doesn't hold a number or a value out of the target type's range. Use it to read data that has a few bad values:

<SqlLogicTest id="reference/sql/expressions/casting/try_cast" />

In a list, each element that fails becomes `NULL`, and the other elements convert:

<SqlLogicTest id="reference/sql/expressions/casting/try_cast_list" />

`TRY_CAST` also returns `NULL` when the two types have no cast between them. A cast between two structs with no field in common fails even with `TRY_CAST`: see [Structs](#structs).

`TRY_CAST` covers only the conversion. An error in the expression it converts still fails the query. [`TRY`](./conditional.md) returns `NULL` for an error anywhere in its expression:

<SqlLogicTest id="reference/sql/expressions/casting/try_cast_scope" />

## Errors of failed casts

A cast fails when the value has no equivalent in the target type. When the value comes from a column, the error names the column:

<SqlLogicTest id="reference/sql/expressions/casting/error_column" />

The error message says why the cast failed:

| Cause | Example | Error |
| --- | --- | --- |
| Text that doesn't hold a value of the type | `CAST('hello' AS INTEGER)` | `Could not convert string 'hello' to INT32` |
| A number out of the type's range | `CAST(300 AS TINYINT)` | `Type INT32 with value 300 can't be cast because the value is out of range for the destination type INT8` |
| More digits than the `DECIMAL` holds | `CAST(12345.6 AS DECIMAL(4, 2))` | `Casting value "12345.6" to type DECIMAL(4,2) failed: value is out of range!` |
| A date in another format | `CAST('03/15/2024' AS DATE)` | `invalid date field format: "03/15/2024", expected format is (YYYY-MM-DD)` |
| A date that doesn't exist | `CAST('2024-02-30' AS DATE)` | `date field value out of range: "2024-02-30"` |
| Two types with no cast between them | `CAST(1 AS DATE)` | `Unimplemented type for cast (INTEGER -> DATE)` |

Error messages use other names for some types. `INT8` in an error is a `TINYINT`, while `INT8` in SQL is a `BIGINT`:

| In errors | Meaning |
| --- | --- |
| `INT8` | `TINYINT` |
| `INT16` | `SMALLINT` |
| `INT32` | `INTEGER` |
| `INT64` | `BIGINT` |
| `BOOL` | `BOOLEAN` |
| `INTEGER_LITERAL` | An integer constant, such as `42` |
| `STRING_LITERAL` | A string constant, such as `'42'` |

A number doesn't cast to a date or a timestamp. Use [`to_timestamp`](../functions/date-and-time.md#to_timestampdouble) for Unix seconds and [`make_date`](../functions/date-and-time.md#make_dateyear-month-day) for a year, a month and a day:

<SqlLogicTest id="reference/sql/expressions/casting/unsupported" />

<a id="casting-rules"></a>

## Casts by type {#casting-operations-matrix}

This table shows which types have a cast between them. Each row is the type of a value:

- **Implicit** lists the types that SereneDB also casts the value to on its own, as an [implicit cast](#implicit-casting).
- **Explicit only** lists the types that the value casts to only when the cast is written, with `CAST`, `::` or `TRY_CAST`.
- A type that neither column lists has no cast from the type of the row.

| From | Implicit | Explicit only |
| --- | --- | --- |
| `BOOLEAN` | - | `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `DECIMAL`, `FLOAT`, `DOUBLE`, `TEXT`, `BIT` |
| `TINYINT` | `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `TEXT`, `BIT` |
| `SMALLINT` | `INTEGER`, `BIGINT`, `HUGEINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `TEXT`, `BIT` |
| `INTEGER` | `BIGINT`, `HUGEINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `TEXT`, `BIT` |
| `BIGINT` | `HUGEINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `TEXT`, `BIT` |
| `HUGEINT` | `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `TEXT`, `BIT` |
| `UTINYINT` | `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `TEXT`, `BIT` |
| `USMALLINT` | `INTEGER`, `BIGINT`, `HUGEINT`, `UINTEGER`, `UBIGINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `UTINYINT`, `TEXT`, `BIT` |
| `UINTEGER` | `BIGINT`, `HUGEINT`, `UBIGINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `UTINYINT`, `USMALLINT`, `TEXT`, `BIT` |
| `UBIGINT` | `HUGEINT`, `DECIMAL`, `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `TEXT`, `BIT` |
| `DECIMAL` | `FLOAT`, `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `TEXT` |
| `FLOAT` | `DOUBLE` | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `DECIMAL`, `TEXT`, `BIT` |
| `DOUBLE` | - | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `DECIMAL`, `FLOAT`, `TEXT`, `BIT` |
| `DATE` | `TIMESTAMP`, `TIMESTAMPTZ` | `TEXT` |
| `TIME` | `INTERVAL`, `TIMETZ` | `TEXT` |
| `TIMESTAMP` | `TIMESTAMPTZ` | `DATE`, `TIME`, `TEXT` |
| `TIMESTAMPTZ` | - | `DATE`, `TIME`, `TIMESTAMP`, `TEXT` |
| `INTERVAL` | - | `TIME`, `TEXT` |
| `TEXT` | - | every other type in this table |
| `BLOB` | - | `TEXT`, `BIT`, `UUID` |
| `BIT` | - | `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT`, `FLOAT`, `DOUBLE`, `TEXT`, `BLOB` |
| `UUID` | - | `TEXT`, `BLOB` |

A cast that the table allows can still fail for a value, as described in [Errors of failed casts](#errors-of-failed-casts). For example, a `BLOB` casts to `UUID` only when it holds exactly 16 bytes.

Each pair of types has its own rules. The sections below give them for the common types.

<a id="lossy-casts"></a>
<a id="overflows"></a>

### Numbers

A cast between number types keeps the value when the target type holds it, and fails when the value is out of the target type's range. A fraction cast to an integer type, or to a `DECIMAL` with fewer decimal places, rounds to the nearest value. A value halfway between two rounds away from zero, so `2.5` gives `3` and `-2.5` gives `-3`.

A `DOUBLE` or a `FLOAT` cast to an integer type is the exception: a value halfway between two rounds to the even one, so `2.5` gives `2` and `3.5` gives `4`. A number constant with a decimal point, such as `2.5`, is a `DECIMAL`:

<SqlLogicTest id="reference/sql/expressions/casting/numbers" />

`NaN` and infinity fail to cast to an integer type.

A number casts to `BOOLEAN` as `false` when it is zero and as `true` otherwise. In the other direction, `true` casts to `1` and `false` to `0`, so `true` fails to cast to a `DECIMAL` without integer digits, such as `DECIMAL(4,4)`:

<SqlLogicTest id="reference/sql/expressions/casting/numbers_and_booleans" />

### Text to numbers

Text casts to a number type when it holds a number. Besides digits, a sign and a decimal point, the text may have:

- spaces before and after the number
- underscores between digits, such as `1_000_000`
- an exponent, such as `1e3`
- a fraction in a cast to an integer type, which rounds as a `DECIMAL` does
- a `0x` prefix and hexadecimal digits, in a cast to an integer type

`DOUBLE` and `FLOAT` also accept `NaN`, `Infinity` and `inf`, in any letter case and with an optional sign:

<SqlLogicTest id="reference/sql/expressions/casting/text_to_numbers" />

### Text to BOOLEAN

Text casts to `BOOLEAN` when it holds one of the words listed in [Boolean type](../types/boolean.md#write-boolean-values), such as `yes`, `off` or `1`. Letter case and spaces around the word don't matter:

<SqlLogicTest id="reference/sql/expressions/casting/text_to_boolean" />

### Text to dates and times

A `DATE` casts from text in the form `YYYY-MM-DD`. A `TIMESTAMP` also takes a time of day after the date, separated by a space or a `T`, in the form `HH:MM` or `HH:MM:SS` with an optional fraction of a second:

<SqlLogicTest id="reference/sql/expressions/casting/text_to_dates" />

A cast to `TIMESTAMPTZ` applies a time zone offset that the text holds, such as `+02` or `Z`. A cast to `TIMESTAMP` ignores the offset.

The words `epoch`, `infinity` and `-infinity` cast to dates and timestamps. The words `now` and `today` don't: use `now()` and `current_date`.

To read text in another format, use [`strptime`](../functions/date-formatting.md) with a format string, or [`to_date`](../functions/date-formatting.md#to_datetext-format):

<SqlLogicTest id="reference/sql/expressions/casting/strptime" />

### Dates, timestamps and times

A `TIMESTAMP` casts to `DATE` by dropping the time of day, and to `TIME` by dropping the date. The time of day of `infinity` and `-infinity` is NULL. A `DATE` casts to `TIMESTAMP` as midnight of that day:

<SqlLogicTest id="reference/sql/expressions/casting/between_dates" />

Casts between `TIMESTAMPTZ` and the types without a time zone use the [`TimeZone`](../types/date-and-time.md#time-zones) setting of the session. A `TIMESTAMPTZ` becomes the local date and time in that zone, and a `TIMESTAMP` is read as a local time there:

<SqlLogicTest id="reference/sql/expressions/casting/time_zones" />

<a id="varchar"></a>

### To TEXT

Values of every type cast to [`TEXT`](../types/text.md). Each type has its own text form, and casting the text back to the type gives the same value:

<SqlLogicTest id="reference/sql/expressions/casting/to_text" />

`UNION` and `VARIANT` values are the exception: their text doesn't record the member or the type that the value had.

The length in `VARCHAR(n)` has no effect, so the cast keeps the whole text.

[`serenedb shell`](../../cli/serenedb-shell.md) displays each value in its `TEXT` form:

```sh
serenedb shell -c "SELECT [1, 2, 3] AS list, {'id': 7} AS struct, TRUE AS flag;"
```

```text
┌───────────┬────────────────────┬─────────┐
│   list    │       struct       │  flag   │
│  int32[]  │ struct(id integer) │ boolean │
├───────────┼────────────────────┼─────────┤
│ [1, 2, 3] │ {'id': 7}          │ true    │
└───────────┴────────────────────┴─────────┘
```

A client that connects to the server, such as psql, receives the PostgreSQL text form of these values by default: `{1,2,3}`, `(7)` and `t`. With the [`sdb_rendering`](../../settings.md#configuration-reference) setting set to `duckdb`, text-format results use the `TEXT` form.

### JSON

A value casts to `JSON` as the matching JSON value: a list becomes an array, a struct an object, and a date a string. Text casts to `JSON` when it holds valid JSON:

<SqlLogicTest id="reference/sql/expressions/casting/json" />

<a id="lists--arrays"></a>
<a id="arrays"></a>

### Lists, arrays and maps

A cast to a list type casts each element. Text casts to a list when it holds the elements in brackets, such as `[1, 2, 3]`, or in braces, such as `{1,2,3}`:

<SqlLogicTest id="reference/sql/expressions/casting/lists" />

A cast to a fixed-size array, such as `FLOAT[3]`, also checks the number of elements:

<SqlLogicTest id="reference/sql/expressions/casting/array_length" />

A cast to a `MAP` type casts each key and each value.

### Structs

A cast to a `STRUCT` type matches fields by name, in any letter case. The result has the fields of the target type, in its order:

- a field missing from the value is `NULL`
- a field missing from the target type is dropped

A `ROW(...)` value has no field names, so its fields match by position:

<SqlLogicTest id="reference/sql/expressions/casting/structs" />

The value and the target type need at least one field in common. A cast between structs with no common field is most likely a mistake, so it fails:

<SqlLogicTest id="reference/sql/expressions/casting/struct_no_common_field" />

### Unions

Casts to and from `UNION` types follow the rules in [UNION type](../types/union.md#union-casts).

### Object names

Text casts to an object identifier type, such as `REGCLASS` for a table or `REGTYPE` for a type, by looking up the object by name. The cast fails when no object has that name:

<SqlLogicTest id="reference/sql/expressions/casting/object_names" />

[Data type compatibility](../../postgresql-compatibility/data-types.md) lists the object identifier types.

## Implicit casts {#implicit-casting}

Where an expression needs a value of another type, SereneDB casts the value on its own when an implicit cast exists. This applies to:

- arguments of functions and operators
- comparisons
- values combined into one column or list
- values written to a table

Where no implicit cast exists, the query fails with an error, and an explicit cast fixes it. Each implicit cast also works as an explicit cast.

<a id="literal-types"></a>

### String constants

A string constant, such as `'2024-03-16'`, takes the type that its place in the query needs. Compared with a `DATE` column, it is a `DATE`. Inserted into a `DECIMAL` column, it is a `DECIMAL`:

<SqlLogicTest id="reference/sql/expressions/casting/literals" />

A function or an operator with versions for several types takes one whose type can read the constant, and among several of them the one for the type of the other argument. So a timestamp minus `'2024-03-15'` is the time between the two, and a time plus `'1 hour'` is an hour later. In a [set operation](../select/set-operations.md), the constant takes the type of its column:

<SqlLogicTest id="reference/sql/expressions/casting/literal_places" />

When several versions are left and all of them take numbers there, it is the one for `DOUBLE PRECISION`, as in `INTERVAL '1 hour' * '2.5'` or `abs('-5')`. When every argument is a string constant and the versions take other types, nothing decides between them, and the call fails. Put the type name before the constant:

<SqlLogicTest id="reference/sql/expressions/casting/literal_overloads" />

### Function arguments and operators

A function or an operator casts an argument of another type when this table has an implicit cast for it:

| From | Casts on its own to |
| --- | --- |
| An integer type | Every number type, except the integer types that can't hold all of its values |
| `DECIMAL` | `DECIMAL` with any precision, `FLOAT` and `DOUBLE` |
| `FLOAT` | `DOUBLE` and `BIGNUM` |
| `DOUBLE` | `BIGNUM` |
| `BIGNUM` | `DOUBLE` |
| `DATE` | Every timestamp type |
| `TIME` | `INTERVAL` and `TIMETZ` |
| `TIMESTAMP_S`, `TIMESTAMP_MS` and `TIMESTAMP` | `TIMESTAMPTZ`, `TIMESTAMPTZ_NS` and the timestamp types of a finer precision |
| `TIMESTAMP_NS` | `TIMESTAMP` |
| `TIMESTAMPTZ_NS` | `TIMESTAMPTZ` |
| An `ENUM` type | `TEXT` |
| A list | A list or a fixed-size array of an element type that the elements cast to |
| A fixed-size array | A list, or an array of the same size, of an element type that the elements cast to |
| A struct | A struct with the same field names, when each field casts to its type |
| A value of any type | A `UNION` type with a member that the value casts to |
| `VARIANT` | Every type |
| `NULL` | Every type |

`sqrt` takes a `DOUBLE`, so it accepts an integer. Adding a `SMALLINT` to a `BIGINT` casts the `SMALLINT` to `BIGINT`. A `DATE` compared with a `TIMESTAMP` is midnight of that day:

<SqlLogicTest id="reference/sql/expressions/casting/widening" />

An integer constant casts to every integer type that holds its value, so `1::SMALLINT + 1` is a `SMALLINT`. [Literal types](../types/index.md) gives the rules for integer and string constants.

Values of other types don't cast to `TEXT` on their own. Cast a number to `TEXT` to pass it to a text function:

<SqlLogicTest id="reference/sql/expressions/casting/no_text" />

[`can_cast_implicitly(value, model)`](../functions/utility.md#can_cast_implicitlysource_value-target_value) returns whether the type of `value` casts on its own to the type of `model`:

<SqlLogicTest id="reference/sql/expressions/casting/can_cast_implicitly" />

### Comparisons

A comparison casts both sides to a common type, as described in [Combined values](#combination-casting). So `1 = '1'` and `TRUE = 1` are both `true`.

A `TEXT` value, such as a column, compared with a number or a date and time type follows the operator:

- Equality tests, such as `=`, `IN` and `IS DISTINCT FROM`, cast the text to the other type. Text that doesn't convert fails the query.
- Ordering tests, such as `<` and `BETWEEN`, need an explicit cast.

`TRY_CAST` compares only the text that converts:

<SqlLogicTest id="reference/sql/expressions/casting/comparisons" />

### Combined values {#combination-casting}

Values that end up in one column or one list are cast to a common type. This happens in:

- list and map constructors, such as `[1, 2.5]`
- `UNION`, `INTERSECT` and `EXCEPT`
- `CASE`, `COALESCE` and the rows of `VALUES`

The common type holds every value:

- an integer and a `DECIMAL` give a `DECIMAL`
- a signed and an unsigned integer give a signed type that holds both, such as `BIGINT` for `INTEGER` and `UINTEGER`
- a `DATE` and a `TIMESTAMP` give a `TIMESTAMP`
- a `TIME` and an `INTERVAL` give an `INTERVAL`
- a `BOOLEAN` and an integer give the integer type, with `true` as `1` and `false` as `0`

<SqlLogicTest id="reference/sql/expressions/casting/combine" />

`UNION`, `INTERSECT` and `EXCEPT` combine text with a value of another type as text. The other places need an explicit cast for that mix:

<SqlLogicTest id="reference/sql/expressions/casting/combine_text" />

Structs with different fields combine into a struct with all of their fields. A field that a value lacks is `NULL`:

<SqlLogicTest id="reference/sql/expressions/casting/combine_structs" />

The fields of nested structs combine the same way, at every level:

<SqlLogicTest id="reference/sql/expressions/casting/combine_nested_structs" />

### INSERT and UPDATE

`INSERT` and `UPDATE` cast each value to the type of its column, as an explicit cast does. A value that doesn't convert fails the statement:

<SqlLogicTest id="reference/sql/expressions/casting/assignment" />

<a id="cast_to_type-function"></a>

## cast_to_type

`cast_to_type(value, model)` casts `value` to the type of `model`. Only the type of `model` matters, so `NULL::INTEGER` works as a model:

<SqlLogicTest id="reference/sql/expressions/casting/cast_to_type_model" />

In a [macro](../statements/create-macro.md), it keeps a result in the type of an argument:

<SqlLogicTest id="reference/sql/expressions/casting/cast_to_type" />

A `CASE` returns one type from all of its branches. In a macro that takes values of several types, `cast_to_type` casts the result of a branch back to the type of the argument. This macro adds a number to the `INTEGER` columns of a table and keeps the other columns as they are. [`COLUMNS(*)`](./star.md#columns-expression) applies it to each column:

<SqlLogicTest id="reference/sql/expressions/casting/cast_to_type_case" />

Without `cast_to_type`, the branches of the `CASE` have different types for the `TEXT` column, and the query fails:

<SqlLogicTest id="reference/sql/expressions/casting/cast_to_type_case_error" />
