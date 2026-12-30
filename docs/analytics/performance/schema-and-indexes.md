---
redirect_from:
    - /docs/cookbook/performance/indexing
    - /docs/cookbook/performance/schema
    - /docs/guides/performance/indexing
    - /docs/preview/guides/performance/indexing
    - /docs/stable/guides/performance/indexing
    - /docs/guides/performance/schema
    - /docs/preview/guides/performance/schema
    - /docs/stable/guides/performance/schema
title: Schema and indexes
description: "Pick column types and keys that keep tables small and queries fast, order data so filters skip rows, and decide when an index pays off."
sidebar_position: 1
split: headings
---

import DocCallout from "@site/src/components/DocCallout";
import SqlLogicTest from "@site/src/components/SqlLogicTest";

This page covers the choices in a table's definition that change how fast queries run: column types, key constraints, the order of the rows and indexes. For full-text, vector and geospatial search, see the [inverted index](../../search/index.md).

## Types

Give every column the type of the values it holds, such as `BIGINT`, `DATE` or `TIMESTAMP`. A string type such as `VARCHAR` can hold any of these values as text, but strings take more space and make filters, joins and aggregations slower. When you load CSV files, the CSV reader can detect the right type of each column for you.

When memory is tight, smaller types, such as `TINYINT`, cut the memory and disk space a query needs. On disk, compression stores small values compactly even in a wide type, but during processing each value takes the full width of its type, so the narrowest type that fits the data uses the least memory.

### Using temporal types

Store dates and times in a temporal type such as `TIMESTAMP` or `DATE`, not as text. Temporal values take less space, and filtering, aggregating and taking them apart is much faster than on the same values written as strings. The difference grows with the size of the table.

A `TIMESTAMP` column works directly with the [`extract` function](../../reference/sql/functions/date-and-time.md#extractfield-from-timestamp):

<SqlLogicTest id="analytics/performance/schema-and-indexes/example_001" />

With the same values stored as `VARCHAR`, the query has to cut the day out of the string, which is slower and easy to get wrong:

<SqlLogicTest id="analytics/performance/schema-and-indexes/example_002" />

[Time series](../time-series.md#dates-compared-with-time-zone-timestamps) shows the time zone pitfalls of `TIMESTAMPTZ` columns.

<DocCallout type="bestPractice">

Store dates and timestamps in temporal types such as `DATE` and `TIMESTAMP` rather than in `VARCHAR`.

</DocCallout>

### Joining on the right type

Give a column of numeric identifiers a numeric type such as `BIGINT`. Joins, filters and aggregations compare numbers faster than strings that spell the same numbers, and numbers take less space.

A self-join on an identifier column, for example, runs best when both the join key and the column it refers to are `BIGINT`:

<SqlLogicTest id="analytics/performance/schema-and-indexes/example_003" />

The same columns as `VARCHAR` give the same result with clearly slower joins, and the gap widens as the data grows.

<DocCallout type="bestPractice">

Don't store numbers as strings, especially columns you join on.

</DocCallout>

## Constraints

`PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` constraints protect the integrity of the data. They guarantee that keys are unique and that references point at existing rows, and every load and update pays to keep that guarantee.

Schemas written for transactional databases such as PostgreSQL usually give every table a primary key and add unique and foreign keys by habit. An analytical schema rarely needs them: a key can help an occasional query, but most analytical workloads gain little from it and pay for it on every write.

Declare a key when:

- your application relies on the guarantee: no duplicate keys, no rows referencing a missing parent;
- a statement requires one: `INSERT ... ON CONFLICT` needs a unique key on its conflict target.

To look rows up or search by a column, create an [index](../../search/inverted-index.md) on it instead of a key.

<DocCallout type="bestPractice">

Leave out `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` unless your data or your statements need them.

</DocCallout>

### Loading into a table with keys

When a table needs keys, the faster order depends on how the rows arrive:

- **One large statement**, such as a `COPY` of a whole file or an `INSERT ... SELECT`: create the keys before the load. Adding a key to loaded rows takes several times as long as checking it during the load: 20,000,000 rows loaded in about 2 seconds into a table with a primary key, a unique key and an index, and in 10 to 13 seconds when they were added afterwards.
- **Many small transactions**: load first and add the keys afterwards with [`ALTER TABLE`](../../reference/sql/statements/alter-table.md): checking them once over the loaded data is cheaper than checking them on every insert. 300 transactions of 1,000 rows loaded 1.4 times faster this way.

<DocCallout type="bestPractice">

Create the keys before a bulk load made of one large statement, and add them after a load made of many small transactions.

</DocCallout>

For the order of an index and a load, see [Performance](../../search/visibility-and-maintenance.md#performance).

## Zonemaps

SereneDB keeps a [zonemap](https://en.wikipedia.org/wiki/Block_Range_Index), also called a min-max index, for the columns of every [general-purpose data type](../../reference/sql/types/index.md#general-purpose-data-types). A zonemap holds the smallest and largest value of each block of rows. Filters in scans and some aggregations use them. With a condition such as `WHERE column1 = 123`, a scan skips every block whose range can't contain the value: a block with values from 1000 to 2000 is skipped for `= 123` and for `< 400`.

With its smallest and largest value a block keeps its number of `NULL`s and, for integers and `DECIMAL`s, the exact sum of its values, or for texts and `BLOB`s the sum of their lengths in bytes. `count`, `sum`, `avg`, `min` and `max` of a whole table, and `sum` and `avg` of the `octet_length` of its texts, use these [without reading the column](../../search/visibility-and-maintenance.md#performance).

### The effect of ordering on zonemaps

Zonemaps work best on ordered columns. In the worst case, a column holds a random number in each row, every block spans nearly the whole range of values, and SereneDB can skip almost none of them. If queries filter selectively on some columns, insert the data sorted by those columns. A partial order still helps. Timestamp columns are often ordered already, since rows tend to arrive in time order.

Queries that need only one end of an ordered column read only that end of the table: `ORDER BY ts DESC LIMIT 100`, or the last seven days of `GROUP BY day ORDER BY day DESC LIMIT 7`. A `GROUP BY` with a plain `LIMIT` stops early too when the table is stored in the order of one of its keys. On an unordered column, these queries skip the blocks that can't hold a row of the result, so with a small limit they still read little.

### Microbenchmark: the effect of ordering

As an example, the [timestamp comparison](#using-temporal-types) was repeated on a `DATETIME` column, once with the rows in ascending order and once unordered:

| Column type | Ordered | Storage size | Query time |
|---|---|--:|--:|
| `DATETIME` | yes | 1.3 GB | 0.6 s |
| `DATETIME` | no  | 3.3 GB | 0.9 s |

Keeping the rows ordered made the column compress 2.5 times smaller, and the query ran 1.5 times faster.

### Ordered integers

Another way to profit from ordering is an `INTEGER` key that grows with each row, in place of a `UUID`, for columns that queries filter on selectively. Random `UUID`s spread over all blocks, so finding one of them means scanning many blocks. In an ordered `INTEGER` column, a scan skips every block except the ones that contain the value.

### Repeated filters

A scan skips the parts of a table in which an earlier scan found no row for the same filter. This helps where a zonemap can't, such as with `url LIKE '%google%'` or `upper(title) = 'HOME'` on unordered texts. The rest of the query may differ, so a dashboard that keeps a condition and moves its time range gets faster as well. The second query with a filter profits from the first one, and with a plain comparison such as `k = 5` or `length(title) > 500`, the third. In the output of [`EXPLAIN ANALYZE`](./query-plans.md#explain-analyze), the `Rows` of the scan's `Column Filter` are the rows it still had to check.

A filter that finds rows in every part of the table gains nothing, and neither does one whose result depends on more than the row, such as `random() < 0.5` or a `TIMESTAMPTZ` cast to `TEXT`, which follows the `TimeZone` setting.

What a scan remembers is where a filter found nothing, never rows or results. It takes at most one bit of memory per row of the table: once that is full, the filters that weren't used for the longest time go first. A restart of the server forgets all of it.

`SET sdb_filter_cache = off` turns this off for a session, and `SET GLOBAL sdb_filter_cache = off` for every session that doesn't set it itself. A scan then remembers nothing and skips nothing on account of an earlier scan. What other scans have remembered stays, for the sessions that have the setting on.

## Indexes

`PRIMARY KEY`, `FOREIGN KEY` and `UNIQUE` [constraints](#constraints) are enforced by the table itself and need no index.

[`CREATE INDEX`](../../search/inverted-index.md) creates an inverted index on the columns you list:

<SqlLogicTest id="analytics/performance/schema-and-indexes/index_001" />

An index can cover several columns, or an expression:

<SqlLogicTest id="analytics/performance/schema-and-indexes/index_002" />

An index has a cost and a benefit:

1. Writes to an indexed table cost more, since every write also updates the index.
2. Selective conditions on the indexed columns, and full-text, vector and geospatial searches, read only the matching rows.

[`EXPLAIN ANALYZE`](./query-plans.md#explain-analyze) shows how a query reads the table.

<DocCallout type="bestPractice">

- Declare primary keys, foreign keys and unique constraints only when your data needs them enforced.
- Index the columns that selective queries filter on, and leave the others unindexed.

</DocCallout>
