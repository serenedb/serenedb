---
redirect_from:
    - /docs/sql/indexes/inverted/modeling
title: What to Index
description: "Plan an inverted index: choose indexed or INCLUDE columns, index expressions such as lower(s), and index arrays. See what adds to the index size."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

Deciding *what* goes into an [inverted index](./index.md) -- which columns, whether to index a raw column or an expression over it, what to merely store for retrieval, and how big the result will be -- is the main modeling decision. This page covers those choices. For the exact `CREATE INDEX` grammar, see the [statement reference](../reference/sql/statements/create-index.md).

## Indexed vs. `INCLUDE`d columns

A column can play one of two roles:

- **Indexed** (`USING inverted (col ...)`) -- searchable with `@@`. The column's tokens go into the inverted structure.
- **`INCLUDE`d** (`INCLUDE (col)`) -- *stored but not searchable*. The raw value is kept in the index's columnstore so a query against the index can return it without a second lookup against the base table.

An index on a table returns every column of its table without `INCLUDE`, since the table keeps all of them; what follows about storing columns matters for an index over a [view](./views.md).

Use `INCLUDE` for columns you frequently *return or filter on* but never *full-text search* -- ids, URLs, prices, timestamps, JSON payloads. An indexed numeric or temporal column serves range filters from the index; to return it or sort by it from the index as well, `INCLUDE` it too.

<DocCallout type="tip">

Returning an `INCLUDE`d column is cheap at query time (it comes straight from the index) but not free overall: the value is **duplicated** into the index's columnstore, so it costs extra disk space and slightly more write/build work. Returning a column the index doesn't store avoids that copy but forces a materialization step against the base table or source -- see [Indexing Views](./views.md#materializing-real-columns). Besides `INCLUDE`d columns and `included()` expressions, the index stores only vector columns and geo columns indexed with `encode_geopoint` or with the default `source` coding of `encode_geojson`, so an indexed text, numeric or temporal column is materialized too. The trade-off is **disk for query speed**: `INCLUDE` the columns you routinely return, and leave rarely-projected ones to materialize.

</DocCallout>

## Indexing expressions

You can index an **expression** over one or more columns, not just a bare column. The query must use the same expression. For example, index `lower(s)` to get case-insensitive exact matching on a verbatim column:

<SqlLogicTest id="search/what-to-index/example_001" />

A cast that changes the expression's type or its value makes another expression, which the query computes from the table: `lower(s)::BYTEA = 'a'::BYTEA` and `lower(s)::"char" = 'a'`, which compares the first byte, return the same rows as without the index, and `@@` on such a cast fails with `@@ requires an inverted-indexed column on one side`. A cast that only renames the type, such as to `name`, still uses the index. A numeric expression still uses the index through a cast that widens it without loss, such as `INTEGER` to `BIGINT`, and a [`->` extraction](./json.md#indexing-raw-json-text) through its casts to `DOUBLE` and `BOOLEAN`.

To store an indexed expression's value in the index, list it a second time with `included()`, as in `(lower(s)) words, (lower(s)) included()`. A query from the index that returns, filters, groups or sorts on the same expression then reads the stored value instead of computing it, so the columns the expression reads don't have to be in the index, and [phrases without positions](./full-text-search.md#phrases-without-positions) work on it.

An expression whose value depends on the session and not only on its row is indexed as it reads with `TimeZone` set to `UTC` and `bytea_output` set to `hex`, whichever session writes the row: functions and casts over `TIMESTAMPTZ`, `TIMESTAMPTZ_NS`, `TIMETZ` and `VARIANT` values follow the `TimeZone` setting, and a cast of a `bytea` value to text follows `bytea_output`. A query that returns, compares, groups or sorts on such an expression computes it from its columns under its own settings, so `=`, `<`, `BETWEEN`, `IN`, `LIKE` and `IS NULL` return the same rows as without the index, while a full-text search with `@@` matches the indexed text. `AT TIME ZONE` fixes the zone: `(ts AT TIME ZONE 'UTC')::VARCHAR` reads the same in every session, and queries on it use the index like on any other expression.

Indexed expressions must reference at least one column, and every function they call must return the same result for the same arguments. Aggregates, window functions, subqueries, volatile functions such as `random()`, and functions that read the clock, the session or the catalog, such as `now()`, `current_user` or `has_table_privilege()`, are rejected at `CREATE INDEX`. Aggregates, window functions and subqueries each fail with an error of their own. For a function the error names it, except for some calls whose arguments are all constants, such as `has_table_privilege('t', 'SELECT')::VARCHAR`, which fail with `Index keys cannot contain expressions with side effects.` alone:

<SqlLogicTest id="search/what-to-index/example_006" />

<SqlLogicTest id="search/what-to-index/example_007" />

Conversions to or from the `reg*` types, such as `regclass` and `regtype`, are rejected too, since their result changes when an object is renamed or dropped. Index the `oid` column instead and compare it with a `reg*` value in the query, as in `oid_column = 'name'::regclass`.

A constant in the expression that can't be computed, such as `CAST(300 AS TINYINT)` or `chr(-1)`, fails `CREATE INDEX` with its error, even in a `CASE` branch that no row reaches.

## Generated columns

A [generated column](../reference/sql/statements/create-table.md) is indexed like any other column -- index the column itself rather than repeating its expression. A `STORED` generated column works directly:

<SqlLogicTest id="search/what-to-index/example_002" />

## Indexing JSON

Semi-structured JSON is indexed by its sub-fields. Prefer the shredded [`VARIANT`](../reference/sql/types/variant.md) type when queries read fields of the documents: it takes less space than `JSON`, and the fields read faster from it. Whole documents return faster from `JSON`, as [Search JSON](./json.md) shows. Index typed sub-field extractions such as `(doc['title']::VARCHAR)`.

The dedicated **[Indexing JSON](./json.md)** page covers the full treatment:

- [converting JSON to `VARIANT`](./json.md#converting-json-to-variant) and [how each sub-field type is indexed](./json.md#how-each-sub-field-type-is-indexed),
- [nested fields](./json.md#nested-fields) and [array fields](./json.md#array-fields),
- [assigning a tokenizer per sub-field](./json.md#assigning-a-tokenizer-per-sub-field),
- [indexing every path of a `JSON` column](./json.md#indexing-every-path-of-a-json-column) when the paths vary or are not known up front, and
- [indexing a `JSON` column as `VARIANT`](./json.md#indexing-a-json-column-as-variant) without changing the column type.

## Indexing arrays

A `TEXT[]` / `VARCHAR[]` column is indexed element-by-element: a row matches if **any** element matches. Tokenization and the operator class apply to each element just as for a scalar text column:

<SqlLogicTest id="search/what-to-index/example_004" />

An array that holds a `NULL` element is not itself `NULL`: `tags IS NULL` matches only rows whose array is `NULL`, and `tags IS NOT NULL` matches every other row, the same way as without the index.

A `JSON[]` or `JSON[N]` key with a dictionary is indexed element by element too, each element by its JSON value: a string element is searched with `@@` like text, and a `null` element is neither a `NULL` array nor a `NULL` element. Number and boolean elements, and strings that convert to one, are reached through a cast of an indexed expression, such as `((doc -> 'tags')::JSON[])::DOUBLE[] @@ ts_between(40, 50, true, true)`. An element that is an object or an array is refused, when the row is written or when the index is created over it; index an expression that returns the values inside it as a `JSON[]` instead, such as `list_transform((doc -> 'items')::JSON[], lambda x: x -> 'name')` for a field of the objects in an array, `json_extract(doc::VARCHAR, '$.items[*].tags[*]')` for a JSONPath with wildcards, or `flatten((doc -> 'matrix')::JSON[][])` for nested arrays. Without a dictionary, each element is indexed as its JSON text.

<SqlLogicTest id="search/what-to-index/example_008" />

## Sizing and cost

The index only stores what you ask it to -- keep it lean:

- **Feature flags** (`frequency`, `position`, `offset`, `norm`) each enlarge the index. Enable only what your queries need -- see [Text Analysis](./text-analysis.md#token-positions-and-feature-flags).
- **`INCLUDE` codecs**: each `INCLUDE`d column can set a `compression` codec (`auto` by default); the codecs are listed in [Columnstore Storage & Compression](../data/compression.md#codecs).
- **Vector columns**: the index kind (`ivf` or `hnsw`) decides how a search narrows -- an `ivf` index takes no sizing options (its number of clusters follows each segment's row count), `m` / `ef_construction` trade build time against query precision for an HNSW graph, and `quant` trades index size against recall (recoverable with `sdb_ann_rescore_width`) -- see [Vector Search](./vector-search.md).
- **Partial indexes**: a `WHERE <predicate>` on `CREATE INDEX` keeps only matching rows in the index -- see [Partial indexes](../reference/sql/statements/create-index.md#partial-indexes).
- **`JSON` columns**: a `JSON` column with a dictionary indexes every path of its documents, so the index holds paths no query reads. The paths themselves add little: the index takes about as much space as one over the same values in columns of their own, and more where the documents have thousands of different keys, each in a few of the rows. To keep the rest out, index the paths you search as expressions.
- Prefer `INCLUDE` over post-hoc materialization for columns you routinely return.

## Limitations

Some column types cannot be searchable keys, and a column or expression takes at most one dictionary as a key; see the [Inverted Index limitations](./index.md#limitations). To search the fields of a `STRUCT` column, index each field as an expression, such as `(s['id']::INTEGER)`.

## See also

- [Inverted Index](./index.md) · [Text Analysis](./text-analysis.md)
- [`CREATE INDEX ... USING inverted`](../reference/sql/statements/create-index.md) -- full syntax
- [`VARIANT` type](../reference/sql/types/variant.md) · [JSON type](../reference/sql/types/json.md)
- [Indexing Views](./views.md) -- indexing expressions over external/view data
