---
redirect_from:
    - /dev/profiling
    - /docs/dev/profiling
    - /docs/preview/dev/profiling
    - /docs/stable/dev/profiling
    - /docs/contribution/profiling
    - /docs/guides/meta/explain_analyze
    - /docs/preview/guides/meta/explain_analyze
    - /docs/stable/guides/meta/explain_analyze
    - /docs/cookbook/meta/explain_analyze
    - /docs/cookbook/performance/explain_analyze
title: "Profiling: EXPLAIN ANALYZE and reading query plans"
sidebar_label: Profiling
description: "Profile a slow query or search with EXPLAIN ANALYZE or enable_profiling, and read the time and row count of each operator in a SereneDB query plan."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

Profiling is essential to help understand why certain queries exhibit specific performance characteristics.
SereneDB contains several built-in features to enable query profiling, which this page covers.
For a high-level example of using `EXPLAIN`, see the [“Inspect Query Plans” page](../meta/explain.md).

When a whole workload is slow rather than one query, start with the [“My Workload Is Slow” checklist](./my_workload_is_slow.md), which covers memory, disks and threads as well as query plans.

[Search Queries](#search-queries) lists what to look for in the profile of a slow full-text or vector search.

## Statements

### The `EXPLAIN` Statement

The first step to profiling a query can include examining the query plan.
The [`EXPLAIN`](../meta/explain.md) statement shows the query plan and describes what is going on under the hood.

### The `EXPLAIN ANALYZE` Statement

The query plan helps developers understand the performance characteristics of the query.
However, it is often also necessary to examine the performance numbers of individual operators and the cardinalities that pass through them.
Prepending a query with `EXPLAIN ANALYZE` both pretty-prints the query plan and executes it, providing run-time performance numbers for every operator, as well as the actual row counts flowing through each operator.

<SqlLogicTest id="cookbook/performance/explain_analyze/example_001" />

Note that the **cumulative** wall-clock time that is spent on every operator is shown. When multiple threads are processing the query in parallel, the total processing time of the query may be lower than the sum of all the times spent on the individual operators.

The text output leaves out the time of each optimizer and planner step. `EXPLAIN (ANALYZE, FORMAT json)` gives them in its `optimizer`, `planner` and `physical_planner` fields.

For multi-file reads (e.g., reading multiple Parquet files), the output includes the file names being read.

Below is an example of running `EXPLAIN ANALYZE` on a join query. The output is a profiling tree showing the `Total Time`, the per-operator wall-clock timings and the actual row counts flowing through each operator (the exact timings vary between runs):

<SqlLogicTest id="cookbook/performance/explain_analyze/example_002" />

The `deterministic` key of `profiling_renderer_settings` prints every timing as zero and leaves out the bytes read and written, in the `text` and `compact` formats, so the output of a query stays the same from run to run.

### The `FORMAT` Option

The `EXPLAIN [ANALYZE]` statement allows exporting to several formats:

-   `text` – default ASCII-art style output
-   `compact` – one operator per line, with its properties after it and its trees indented below it
-   `graphviz` – produces a DOT output, which can be rendered with [Graphviz](https://graphviz.org/)
-   `html` – produces an HTML output, which can be rendered with [treeflex](https://www.jsdelivr.com/package/npm/treeflex)
-   `json` – produces a JSON output
-   `mermaid` – produces a [Mermaid](https://mermaid.js.org/) flowchart

To specify a format, use the `FORMAT` tag:

<SqlLogicTest id="cookbook/performance/profiling/example_001" />

## Pragmas

SereneDB supports several pragmas for turning profiling on and off and controlling the level of detail in the profiling output.

The following pragmas are available and can be set using either `PRAGMA` or `SET`. They can also be reset using `RESET`, followed by the setting name. For more information, see [Profiling](../../reference/settings.md#profiling) on the settings page.

| Setting                                                                                                                                                                            | Description                                     | Default                                                  | Options                                                                                                                                                            |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`enable_profiling`](../../reference/settings.md#enable-profiling), [`enable_profile`](../../reference/settings.md#enable-profiling)     | Turn on profiling                               | `query_tree`                                             | `query_tree`, `json`, `query_tree_optimizer`, `no_output`                                                                                                          |
| [`profiling_coverage`](../../reference/settings.md#profiling-coverage)                                                                                        | Set the operators to profile                    | `SELECT`                                                 | `SELECT`, `ALL`                                                                                                                                                    |
| [`profiling_output`](../../reference/settings.md#profiling-output)                                                                                            | Set a profiling output file                     | The standard error of `serened`                          | A filepath                                                                                                                                                         |
| [`tracked_metrics`](../../reference/settings.md#logging-metrics-and-profiling) | Enable specific metrics | `[*]` | A list of metric glob patterns, e.g. `['query.*', 'optimizer.*']` |
| [`disable_profiling`](../../reference/settings.md#disable-profiling), [`disable_profile`](../../reference/settings.md#disable-profiling) | Turn off profiling                              |                                                          |                                                                                                                                                                    |

## Table Functions

SereneDB provides table functions to enable and disable profiling, consolidating multiple settings into a single call.

### `enable_profiling()`

The `enable_profiling()` function configures profiling with the specified options.

<SqlLogicTest id="cookbook/performance/profiling/example_002" />

| Parameter       | Type                      | Description                                                                      |
| --------------- | ------------------------- | -------------------------------------------------------------------------------- |
| `metrics`       | `LIST`, `STRUCT`, or JSON | Specifies which metrics to enable                                                |
| `save_location` | `VARCHAR`                 | File path for profiling output                                                   |
| `coverage`      | `VARCHAR`                 | Query coverage: `'select'` or `'all'`                                            |
| `format`        | `VARCHAR`                 | Output format: `'query_tree'`, `'json'`, `'query_tree_optimizer'`, `'no_output'` |

All parameters are optional and named. You can also pass metrics as an unnamed parameter:

<SqlLogicTest id="cookbook/performance/profiling/example_003" />

### `disable_profiling()`

The `disable_profiling()` function turns off profiling.

<SqlLogicTest id="cookbook/performance/profiling/example_004" />

<a id="detailed-profiling"></a>

## Metrics

SereneDB supports a wide range of metrics that can be enabled or disabled independently.

## Search Queries

A full-text or vector search runs as a scan of an inverted index. `EXPLAIN` names that scan `IRESEARCH_SCAN`. `EXPLAIN ANALYZE` names every scan `TABLE_SCAN` and shows what the index did in sections of the search's scan, which [Inverted Index Scans](#inverted-index-scans) describes line by line.

These lines show where a slow search spends its time:

| The profile shows | What it means | What helps |
|---|---|---|
| A ranked query with a `TOP_N` above the scan, or with `Rows` under `Index Filter Execute` close to the `Estimated Matches` of its filter | The index scored every match | The query shape and filters that [WAND pruning](../../sql/indexes/inverted/ranking.md#top-k-queries-and-wand-pruning) needs. A column ranked by `BM25` with `b` above 0 also needs `norm` in its [dictionary](../../sql/indexes/inverted/text-analysis.md#token-positions-and-feature-flags) |
| A `Column Filter` whose `Rows Removed` is close to its `Rows` | A condition the index can't answer is checked on each row the index returns, and in a vector search on every row | Index the column the condition reads: a comparison, a range or a match on an indexed column joins the `Index Filter` |
| `Posting Lists` in the thousands under a prefix, a pattern or a fuzzy match | The filter reads one list for each word it matches, in each segment | A longer prefix or a smaller edit distance |
| A vector search with `Exact: brute force over the stored vectors` on its scan | The distance of every stored vector was computed | The [query shape the index serves](../../sql/indexes/inverted/vector-tuning.md#query-shape) |

An `hnsw` index finds the nearest vectors while the scan chooses its plan, so most of the search's time shows under the plan's `Plan` line.

## Inverted Index Scans

In `EXPLAIN ANALYZE` and in the profiling output, a scan over an inverted index shows what the index did in sections of the scan's own box, and the box's time covers the whole scan.

<SqlLogicTest id="cookbook/performance/profiling/example_005" />

`Index Filter Prepare` is the time the index spends getting ready for the query, summed over threads:

| Line | Meaning |
|---|---|
| `Total` | The whole preparation, the filters included |
| `Snapshot` | Opening the index for the query |
| `Segments` | How many index segments the query reads, of how many the index has: a segment none of whose rows can pass the scan's column filters is skipped |
| `Stats` | Gathering the statistics a ranking function needs |

Below these lines is the filter the index ran, drawn as `EXPLAIN` draws the scan's `Index Filter`, with the numbers of each filter: how many posting lists it opened (`Posting Lists`) and how many documents they hold (`Postings`), the index's estimate of the documents it matches (`Estimated Matches`) and the time spent preparing it, such as looking up its terms or expanding a pattern (`Time`; `Total` adds the filters below it). Filters over n-grams, geo shapes or vectors, and filters that match every row, leave `Posting Lists` and `Postings` out. In a vector search, the tree starts with the vector search, with the scan's other index filters below it.

`Index Filter Execute` is the time spent choosing and running the index's execution plans (`Total`) and the documents they produced (`Rows`). Below these lines is one tree per kind of execution plan that ran. Each plan shows how many times the scan chose it (`Plans`) and the time that took (`Plan`), how many times the scan called it (`Calls`), the time spent running it (`Time`; `Total` adds the parts below it) and how many documents it produced (`Rows`). Both counts depend on how the scan's threads split the work. In a query that orders by a ranking function with a `LIMIT`, `Rows` counts the documents offered to the top results. The plans do not follow the shape of the filter: one filter can run as several kinds of plan, and one plan can run several filters. The plan names identify the plans the index chose and can change between releases.

A query over the term dictionary, such as `ts_dict_agg`, has one plan per segment: the one that finds the documents its `WHERE` matches, as the walk over the dictionary asks for them. Its `Rows` counts those documents, and walking the dictionary is the scan's own time. Without a `WHERE`, and with no deleted rows, the counts come from the dictionary itself and `Index Filter Execute` is left out.

`SET sdb_index_profile_nodes = true` adds the nested parts of each execution plan below it. Each part shows the filter it runs (`Filter`), how many times its plan called it (`Calls`) and the documents it matched (`Rows`). A part that marks a window of documents at a time counts the documents it added to the window, or removed from it when it excludes them, so in an `OR` a part counts only the documents the parts before it had not marked. Their times are estimated from the calls they timed (`Timed`), about one in 32, and the query runs slower while the setting is on, so they compare the parts of a plan rather than measure them exactly. Parts that are called very often for very little work each time can add up to more than the time of the plan they belong to; the plan then shows no time of its own.

`Column Filter` draws the checks the scan runs on column values: its column filters (`Column`, or `Dynamic Column` for a filter the query tightens while it runs), the column form of filters that can run either way when the scan checks them on columns (`EXPLAIN` shows them as `Index or Column Filter`), the exact checks behind index filters that the index can only approximate (`Verify: table filter`, which `EXPLAIN` shows as `Table Filter`), filters over several columns of a row (`Row`), filters on the ranking score (`Score`) and filters on columns the index does not store, which run when the scan looks the rows up (`Verify: lookup`). Above them:

| Line | Meaning |
|---|---|
| `Rows` | The rows the index handed to the checks |
| `Rows Removed` | The rows the checks removed |
| `Time` | The time spent checking them |

`Rows`, `Rows Removed` and `Time` appear when the query counts rows, orders by a ranking function with a `LIMIT` or searches vectors. Other scans check the filters while they read the columns and leave them out.

`Lookup` appears when the scan looks its rows up in the indexed table or view:

| Line | Meaning |
|---|---|
| `Source` | Where the scan looks the rows up, as `EXPLAIN` shows it in `Lookup` |
| `Rows` | The rows the scan looked up |
| `Rows Removed` | The rows that did not come back: a filter on a column the index does not store removed them, or they are no longer in the source |
| `Time` | The time spent looking the rows up |

`EXPLAIN (ANALYZE, FORMAT compact)` prints each section on its own line below the scan, with its trees indented below it, and the JSON output has each section as an object among the scan's details.

Removing `operator.index_profile` from [`tracked_metrics`](../../reference/settings.md#logging-metrics-and-profiling) leaves the sections out.

## Notation in Query Plans

In query plans, the [hash join](https://en.wikipedia.org/wiki/Hash_join) operators adhere to the following convention:
the _probe side_ of the join is the left operand, while the _build side_ is the right operand.

Join operators in the query plan show the join type used:

-   Inner joins are denoted as `INNER`.
-   Left outer joins and right outer joins are denoted as `LEFT` and `RIGHT`, respectively.
-   Full outer joins are denoted as `FULL`.

A `LOOKUP_JOIN` reads columns of rows its left input picked — after a `TOP_N`, a `LIMIT` or a `SAMPLE` — from the scan on its right. The right scan is not run as a scan: it reads only the rows the left input produces, and its row count in `EXPLAIN ANALYZE` is the number of rows it read. Its `Key` names the row ids it finds the rows by:

| Scan on the right | `Key` |
|---|---|
| Parquet files | `file_index, file_row_number` |
| CSV and JSON files | `file_index, file_offset`, the byte offset of the row in its file |
| A PostgreSQL table | `ctid` |
| A table, or an inverted index on one | `rowid` |
| An inverted index | `iresearch_pk`, the row's address in the index |
| The source of an inverted index (`INDEX_SOURCE`) | the [row identity](../../sql/indexes/inverted/views.md#row-identity) the index stores, named as its source names it: `rowid` for a table, `ctid` for a PostgreSQL view, `file_index, file_row_number` for a Parquet glob |

A row that is no longer in the source produces no output row. It is used when the `TOP_N`, `LIMIT` or `SAMPLE` keeps at most [`late_materialization_lookup_max_rows`](../../reference/settings.md#query-execution-and-the-optimizer) rows; `SET late_materialization_lookup_max_rows = 0` turns it off, and the plan then joins the scan with itself on the row ids (a `HASH_JOIN`), as long as the limit is at most `late_materialization_max_rows`. Scans of CSV and JSON files and of PostgreSQL tables use it only when the file or the [server](../../integrations/databases/postgresql.md#remote-servers) is remote; a local one is read in one pass. Over an inverted index, two `LOOKUP_JOIN`s can sit one above the other: one reads the columns the index stores, the other reads the remaining columns from the indexed table or view (an `INDEX_SOURCE` on its right, keyed by the row identity the index stores).

A `HASH_GROUP_BY` can return the groups of the result itself, in order, so that no `TOP_N` sits above it: under an `ORDER BY` that lists exactly its group keys, or under a plain `LIMIT`, when the limit plus the offset is at most 16384. It then shows `Top`, the `Order By` it returns its groups in and, for an `ORDER BY` with an `OFFSET`, `Offset`. Under a plain `LIMIT k OFFSET n` it shows `Top: k+n` and no `Offset`, the `LIMIT` above it skips the first `n` rows, and `Order By` is the order the plan picked, since without an `ORDER BY` the order of the rows is not guaranteed.

A `HASH_GROUP_BY` without aggregate functions, or a `SELECT DISTINCT`, under a plain `LIMIT` whose limit plus offset is at most 100000 becomes a `LIMITED_DISTINCT` instead. Otherwise the `TOP_N` or the `LIMIT` stays above the aggregate, as it does above a `PERFECT_HASH_GROUP_BY`, which the plan picks for integer or date keys with a small range, and above a `PARTITIONED_AGGREGATE`. The `HASH_GROUP_BY` still bounds its groups, and shows `Group Limit` with the limit plus the offset, when the limit plus the offset is above 16384 and when the `ORDER BY` leaves out a group key. It shows neither `Top` nor `Group Limit` with `ROLLUP`, `CUBE` or more than one grouping set, `GROUPING()`, a `HAVING` on an aggregate, an `ORDER BY` with a term that is not a group key, or an operator other than a projection, such as a window or a join, between the aggregate and the `ORDER BY` or `LIMIT`, under an `ORDER BY` with an aggregate that has its own `ORDER BY`, such as `string_agg(s, ',' ORDER BY s)`, and when the plan computes `DISTINCT` aggregates of different arguments, or a `DISTINCT` aggregate, `mode`, `histogram` or `entropy` next to other aggregates, in branches it joins on the group keys. When it computes a `DISTINCT` aggregate, `mode`, `histogram` or `entropy` without such branches, the plan turns `GROUPING()` into a constant, and the aggregate shows `Top`. A group key that is or holds an `INTERVAL`, `TIME WITH TIME ZONE`, `BIT` or `VARIANT` shows neither under an `ORDER BY` of it; under a plain `LIMIT` it shows `Top`, or `Group Limit` when the value sits in a `MAP`, a `UNION` or an exported aggregate state. An `ORDER BY` whose limit plus offset is above 5000 rows and above 0.7% of the estimated groups is planned as a sort instead of a `TOP_N`, with neither on the aggregate below it.
