---
redirect_from:
- /docs/guides/performance/schema
- /docs/preview/guides/performance/schema
- /docs/stable/guides/performance/schema
title: "Schema: column types and key constraints"
sidebar_label: Schema
description: "Pick column types such as TIMESTAMP and BIGINT for SereneDB tables, decide when to declare keys, and when to add them in a bulk load."
split: page
---

import DocCallout from "@site/src/components/DocCallout";
import SqlLogicTest from "@site/src/components/SqlLogicTest";

## Types

It is important to use the correct type for encoding columns (e.g., `BIGINT`, `DATE`, `TIMESTAMP`). While it is always possible to use string types (`VARCHAR`, etc.) to encode more specific values, this is not recommended. Strings use more space and are slower to process in operations such as filtering, join, and aggregation. When loading CSV files, you may leverage the CSV reader's auto-detection mechanism to determine the correct types for CSV inputs.

If you run in a memory-constrained environment, using smaller data types (e.g., `TINYINT`) can reduce the amount of memory and disk space required to complete a query. SereneDB's bitpacking compression means small values stored in larger data types will not take up larger sizes on disk, but they will take up more memory during processing – hence, using the most restrictive types possible when creating columns is necessary to reduce memory consumption.

### Using Temporal Types

Encode temporal data with a native temporal type such as `TIMESTAMP` or `DATE` rather than storing it as text. Native temporal types are stored more compactly and are substantially faster to filter, aggregate and extract parts from than the equivalent string representation, and the gap grows as tables get larger.

With a `TIMESTAMP` column, you can operate on the value directly with the [`extract` datetime function](../../reference/sql/functions/date-and-time.md#extractfield-from-timestamp):

<SqlLogicTest id="cookbook/performance/schema/example_001" />

Storing the same value as a `VARCHAR` forces slower and more error-prone string manipulation to obtain the same result:

<SqlLogicTest id="cookbook/performance/schema/example_002" />

<DocCallout type="bestPractice">

Store dates and timestamps using temporal types such as `DATE` and `TIMESTAMP` rather than `VARCHAR`.

</DocCallout>

### Joining on the Right Type

When a column holds numeric identifiers, define it with a numeric type such as `BIGINT` rather than `VARCHAR`. Joins, filters and aggregations on native numeric types are faster than the same operations on strings encoding the same values, because numeric comparisons are cheaper than string comparisons and the values are stored more compactly.

For example, a self-join on an identifier column performs best when both the join key and the referenced column are typed as `BIGINT`:

<SqlLogicTest id="cookbook/performance/schema/example_003" />

Defining those same columns as `VARCHAR` produces identical results but materially slower joins, and the difference becomes more pronounced as the data grows.

<DocCallout type="bestPractice">

Avoid representing numeric values as strings, especially if you intend to perform e.g., join operations on them.

</DocCallout>

## Constraints

`PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` constraints are integrity tools. They guarantee that keys are unique and that references point at existing rows, and every load and update pays to keep that guarantee.

Schemas written for transactional databases such as PostgreSQL usually give every table a primary key and add unique and foreign keys out of habit. An analytical schema rarely needs them: a key can help an occasional query, but most analytical workloads gain little from one while paying for it on every write.

Declare a key when:

- your application relies on the guarantee: no duplicate keys, no rows referencing a missing parent;
- a statement requires one: `INSERT ... ON CONFLICT` needs a unique key on its conflict target.

To look rows up or search by a column, create an [index](../../search/inverted-index.md) on it rather than a key.

<DocCallout type="bestPractice">

Leave out `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY` unless your data or your statements need them.

</DocCallout>

### Loading Into a Table With Keys

When a table needs keys, the faster order depends on how the rows arrive:

- **One large statement**, such as a `COPY` of a whole file or an `INSERT ... SELECT`: create the keys before the load. Adding a key to loaded rows takes several times as long as checking it during the load: 20,000,000 rows loaded in about 2 seconds into a table with a primary key, a unique key and an index, and in 10 to 13 seconds when they were added afterwards.
- **Many small transactions**: load first and add the keys afterwards with [`ALTER TABLE`](../../reference/sql/statements/alter-table.md): checking them once over the loaded data is cheaper than checking them on every insert. 300 transactions of 1,000 rows loaded 1.4 times faster this way.

<DocCallout type="bestPractice">

Create the keys before a bulk load made of one large statement, and add them after a load made of many small transactions.

</DocCallout>

For the order of an index and a load, see [Performance](../../search/visibility-and-maintenance.md#performance).
