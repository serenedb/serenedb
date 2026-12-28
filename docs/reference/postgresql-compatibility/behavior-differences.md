---
redirect_from:
    - /docs/compatibility/non-deterministic_behavior
    - /docs/compatibility/order_preservation
    - /docs/compatibility/sql_quirks
    - /docs/operations_manual/non-deterministic_behavior
    - /docs/preview/operations_manual/non-deterministic_behavior
    - /docs/stable/operations_manual/non-deterministic_behavior
    - /docs/contribution/non-deterministic_behavior
title: Behavior differences
description: "Know when SereneDB returns rows in another order, how to make results repeatable, and which SQL results may surprise you."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

This page lists behavior that can surprise you: results that change from run to run, row order without `ORDER BY`, and SQL that gives other results than you may expect. [Behavioral differences from PostgreSQL](./sql.md#behavioral-differences-from-postgresql) lists the places where SereneDB differs from PostgreSQL on purpose.

## Results that vary between runs

A few operations can give different results for the same query and data. These cases are expected. [Working around non-determinism](#working-around-non-determinism) shows how to get the same result every time.

### Set semantics

A query result is a set of rows, so without `ORDER BY` the rows may come back in any order. SereneDB uses this freedom to run queries on several threads, and the order can also change with the hardware, the operating system and the build. Run this query several times, and the result can be `A`, `B` or `B`, `A`:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/set_semantics" />

Both orders are correct.

### Different results on different platforms: `array_distinct`

The order of the elements that `array_distinct` returns can differ between platforms:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/array_distinct" />

`[A, B]` and `[B, A]` are both valid results of this query.

### Floating-point aggregate operations with multi-threading

When an aggregate over floating-point values runs on several threads, the values are added up in an order that changes from run to run. Rounding then makes the last digits of `stddev`, `corr` and similar aggregates differ:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/float_aggregates" />

Since `x` comes from `random()`, every group has a standard deviation of about `0.289` and a correlation of about `0`. Only the low-order digits change between runs.

### Working around non-determinism

Most queries don't need a repeatable result. Where one does, these steps help:

1. Run the query on one thread, so that multi-threading can't change the result:

   <SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/threads" />

2. Sort the result. [`ORDER BY ALL`](../sql/select/index.md#order-by-all) sorts by every column:

   <SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/order_by_all" />

   Sort a list with [`list_sort`](../sql/functions/lists-and-arrays.md#list_sortlist-col1-col2):

   <SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/list_sort" />

   A shuffle that always gives the same order also works, such as sorting by a hash of the columns.

## Row order without ORDER BY

With the `preserve_insertion_order` [setting](../settings.md) on, many operations return rows in the order they read them, as data frame libraries do. The setting is off by default: operations that run in parallel then return rows in any order, unless the query has an `ORDER BY`.

### Example

This table is used below:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/insertion_order_table" />

This query returns the rows with an odd `x`:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/odd_rows" />

The row `(1, 'a')` comes before `(3, 'c')`, which is the order the table stores them in. Only with `preserve_insertion_order` on does the query promise that order: see [Insertion order](#insertion-order).

### Clauses

With `preserve_insertion_order` on, these clauses keep the order of the rows they read:

- `COPY` (see [Insertion order](#insertion-order))
- `FROM` with one table
- `LIMIT`
- `OFFSET`
- `SELECT`
- `UNION ALL`
- `WHERE`
- Window functions with an empty `OVER` clause
- Common table expressions and subqueries in `FROM` that contain only the clauses of this list

<DocCallout type="tip">

`row_number() OVER ()` turns the order of the rows into a column, which the operations that may reorder rows can then use. A table also has the `rowid` pseudo-column for the same purpose.

</DocCallout>

These operations may change the order of rows:

- `FROM` with several tables or subqueries
- `JOIN`
- `UNION`
- `USING SAMPLE`
- `WHERE` with a subquery such as `IN (SELECT ...)` or `EXISTS`, with `= ANY` over an array, or with a long `IN` list
- Aggregation over the whole table: [order-sensitive aggregate functions](../sql/functions/aggregates.md#order-by-clause-in-aggregate-functions) receive their rows in any order, unless the function call has its own `ORDER BY`
- `GROUP BY`, for its input and its output
- `ORDER BY`, because rows with equal sort keys can come back in any order (the sort is not [stable](https://en.wikipedia.org/wiki/Stable_algorithm))
- Scalar subqueries

### Insertion order

With `preserve_insertion_order` on, these file readers return rows in the order of the file:

- The [CSV reader](../../data/formats/csv.md#order-preservation) (`read_csv`)
- The [JSON reader](../../data/formats/json.md) (`read_json`)
- The [Parquet reader](../../data/formats/parquet.md) (`read_parquet`)
- The [Arrow reader](../../data/formats/arrow.md) (`read_arrow`)
- [`read_text` and `read_blob`](../../data/index.md#read-many-files), which return one row per file in the order of the file list

Tables follow it too:

- `INSERT ... SELECT`, `CREATE TABLE ... AS` and `COPY ... FROM` store the rows in the order of their source. Rows of later statements lie behind them, in the order the transactions commit. [`MERGE`](../sql/statements/merge-into.md) and `INSERT ... ON CONFLICT DO UPDATE` add their rows in any order.
- A query that uses only the [clauses](#clauses) above returns the rows of a table in the order the table stores them, and so does a search through an [inverted index](../../search/index.md) on the table. A [vector search](../../search/vector-search.md) without `ORDER BY` returns its rows in any order.
- `row_number() OVER ()` and the [`rowid`](../sql/select/index.md#row-ids) count the rows in that order.

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/insertion_order_of_a_table" />

The first rows a statement writes to a table with the setting on settle it for that table: it keeps the order of its rows from then on, in every session. `CREATE OR REPLACE TABLE` settles it anew for the new rows. Deletes, [compaction](../../search/visibility-and-maintenance.md#background-compaction), [`VACUUM`](../sql/statements/vacuum.md) and a restart don't change it, also while the setting is off. Rows written while the setting is off go behind the rows that are there, in any order among themselves. An `UPDATE` can move the rows it changes to the end of the table.

A table with a [sort key](../sql/statements/create-table.md#sort-keys) stores its rows in the order of the key, whatever the setting says. While the setting is off, use `ORDER BY` when the order of a table's rows matters.

`preserve_insertion_order` is listed with the [query execution settings](../settings.md#query-execution-and-the-optimizer) and is off by default. Turn it on or off with `SET`:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/preserve_insertion_order" />

## Aggregating empty groups

On an empty group, `sum`, `list` and `string_agg` return `NULL`, where `0`, `[]` and `''` might be expected. The [SQL standard](https://blog.ansi.org/sql-standard-iso-iec-9075-2023-ansi-x3-135/) asks for this. The list function [`list_sum`](../sql/functions/lists-and-arrays.md#list_-rewrite-functions) also returns `NULL` for an empty list, and [`list_dot_product`](../sql/functions/lists-and-arrays.md#list_inner_productlist1-list2) returns `0`.

## 0 vs. 1-based indexing

Positions start at 1 almost everywhere, as standard SQL asks: in indexing and slicing of strings and lists, and in window functions such as `row_number`, `rank` and `dense_rank`. [JSON functions count from 0](../../data/formats/json.md#indexing), as in PostgreSQL, whose docs describe [0-based indexing for the JSON data type](https://www.postgresql.org/docs/17/functions-json.html#FUNCTIONS-JSON-PROCESSING).

Strings, lists and similar types start at 1:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/indexing_list" />

JSON arrays start at 0:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/indexing_json" />

The vectors of the system catalogs, such as `pg_index.indkey`, start at 0 too, as in PostgreSQL. An array always starts at 1, also one that is cast from such a vector, where PostgreSQL's keeps the 0:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/indexing_vector" />

## Types

### `UINT8` vs. `INT8`

`UINT8` and `INT8` name integer types of different sizes:

- `UINT8` is `UTINYINT`, an unsigned integer of 8 bits.
- `INT8` is `BIGINT`, a signed integer of 8 bytes.

The number in `INT1`, `INT2` and `INT4` counts bytes, and the number in `INT16`, `INT32` and `INT64` counts bits. The `UINT` names count only bits, from `UINT8` to `UINT128`, so a name such as `UINT4` doesn't exist. 8 fits both readings: `UINT8` reads it as bits, and `INT8` as bytes.

### Literals, timestamps and arrays

These differ from PostgreSQL, and a query ported from it may need a change:

- **Integer literals:** next to a value of another integer type, a literal takes that type when the type can hold it. So `32767::SMALLINT + 1` is a `SMALLINT` sum, which overflows. In PostgreSQL the sum works, because the literal `1` is always an `integer` there. See [Integer literals](../sql/types/index.md#integer-literals).
- **Exponents:** a number with an exponent, such as `1.5e3`, is a `DOUBLE`. PostgreSQL reads it as an exact `numeric`. See [Decimal numbers and exponents](../sql/types/index.md#other-numeric-literals).
- **Text compared with `NUMERIC(p, s)`:** the string is rounded to the scale of the column before the comparison. Cast it to `NUMERIC` to compare all of its digits, which is what PostgreSQL compares.
- **Extra decimals in timestamp text:** `TIMESTAMP_S` and `TIMESTAMP_MS` round them, and the other timestamp types cut them off. PostgreSQL always rounds. See [Timestamp types and their precision](../sql/types/date-and-time.md#timestamp-types).
- **`now`, `today` and `yesterday`:** these words fail as timestamp text, with `invalid timestamp field format`. PostgreSQL accepts them. Use `now()` and `current_date`. See [Errors in timestamp text](../sql/types/date-and-time.md#text-errors).
- **Session time zone:** `TimeZone` defaults to `Etc/UTC`, whatever the time zone of the operating system. PostgreSQL takes its default from the operating system. See [Session time zone](../sql/types/date-and-time.md#time-zones).
- **Array dimensions:** `INTEGER[3]` is a fixed-length `ARRAY`, where PostgreSQL ignores the number. `INTEGER[]` holds plain lists and a list of lists needs `INTEGER[][]`, where in PostgreSQL both types hold arrays with any number of dimensions. Inner lists can have different lengths, which PostgreSQL doesn't allow.
- **Negative subscripts:** `tags[-1]` is the last element of a list. In PostgreSQL it is `NULL` for an array that starts at 1. See [Dimensions and bounds](../sql/types/arrays-and-lists.md#postgresql-arrays).

## Expressions

### Results that may surprise you

This query runs each expression on an attached PostgreSQL server and in SereneDB, and shows both results side by side. Where the two columns match, SereneDB gives the PostgreSQL result. They differ for `1 = true` and `1 = '1.1'`: PostgreSQL rejects both, and SereneDB converts the values and returns `true`:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences_pgscan/comparisons" />

Two of these results need a word:

- `-2^2` is `4`, because the unary minus binds tighter than `^`, as in PostgreSQL. Write `-(2^2)` or [`-pow(2, 2)`](../sql/functions/numeric.md#powx-y) to get `-4`.
- `1 IN (0, NULL)` is `NULL`, since the `NULL` stands for an unknown value. With a list, `1 IN [0, NULL]` is `false`:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences_pgscan/in_list" />

### `NaN` values

`'NaN'::FLOAT = 'NaN'::FLOAT` and `'NaN'::FLOAT > 3` are both true. IEEE-754 says otherwise, but this way floating-point types have a total order, like every other type. As a result, `greatest` and `least` treat `NaN` as larger than any number: `greatest(1, 'NaN'::FLOAT)` is `NaN`.

### `age` function

`age(x)` computes `current_date - x`, from midnight of today, where `current_timestamp - x` might be expected. PostgreSQL does the same.

### Extract functions

`list_extract` and `map['key']` return `NULL` for a position or key that doesn't exist, and `map_extract` returns an empty list. `struct_extract` fails with an error, because the keys of a struct are like columns.

## Columns and sampling

### Automatic column deduplication in `SELECT`

When two columns have the same name, the first one hides the others:

<SqlLogicTest id="reference/postgresql-compatibility/behavior-differences/column_shadowing" />

### Case insensitivity for `SELECT`ing columns

A query finds a column whatever its case is, with and without quotes, when no column has the exact name. When `file.parquet` has the columns `A` and `a`, `SELECT a` returns `a` and `SELECT "A"` returns `A`. See [Names in queries](../sql/identifiers-and-keywords.md#columns-in-queries).

### `USING SAMPLE`

`USING SAMPLE` is written after `WHERE` and `GROUP BY`, in the same place as `LIMIT`. Unlike `LIMIT`, it applies before both of them.
