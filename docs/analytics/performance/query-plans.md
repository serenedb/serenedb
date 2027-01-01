---
redirect_from:
    - /docs/cookbook/meta/explain
    - /docs/cookbook/performance/profiling
    - /docs/sql/statements/profiling
    - /docs/guides/meta/explain
    - /docs/preview/guides/meta/explain
    - /docs/stable/guides/meta/explain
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
title: Query plans and profiling
description: "Read a query's plan with EXPLAIN, measure each operator with EXPLAIN ANALYZE or profiling settings, and find where a slow query or search spends its time."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB runs every query as a plan: a tree of operators, each of which takes rows from the operators below it and passes its own rows up. `EXPLAIN` shows the plan a query would run, `EXPLAIN ANALYZE` runs the query and shows how much time and how many rows each operator took, and the profiling settings record the same for every query a session runs. [Search queries](#search-queries) lists what to look for in the profile of a slow full-text or vector search.

When a whole workload is slow rather than one query, start with the [My workload is slow checklist](./index.md#my-workload-is-slow), which covers memory, disks and threads as well as query plans.

<a id="statements"></a>
<a id="the-explain-statement"></a>

## `EXPLAIN`

Put `EXPLAIN` in front of a query to see its plan without running it:

<SqlLogicTest id="analytics/performance/query-plans/statement_001" hideResult />

The plan `EXPLAIN` prints is the physical plan, the one SereneDB will run. Before a query runs, the optimizer rewrites its plan into one that is faster to run. A query over a single table gives a plan of one scan:

<SqlLogicTest id="analytics/performance/query-plans/example_001" />

A join with a filter gives a tree:

<SqlLogicTest id="analytics/performance/query-plans/example_002" />

Since `EXPLAIN` doesn't run the query, the row counts it shows are estimates: `est=N` in the `compact` format, a `~N rows` line in the default `text` format. SereneDB estimates them from the statistics of the tables and from rules for each kind of operator.

A table scan names the table it reads in its `Table` line.

<a id="additional-explain-settings"></a>

### Choosing the plans to print

The `explain_output` setting chooses which plans `EXPLAIN` prints.

`physical_only`, the default, prints only the physical plan:

<SqlLogicTest id="analytics/performance/query-plans/example_003" />

`optimized_only` prints only the optimized logical plan:

<SqlLogicTest id="analytics/performance/query-plans/example_004" />

`all` prints the logical plan before optimization, the optimized logical plan and the physical plan, each after a line with its name (`logical_plan`, `logical_opt`, `physical_plan`):

<SqlLogicTest id="analytics/performance/query-plans/example_005" />

### Options

`EXPLAIN` takes the options of PostgreSQL in parentheses, each with a Boolean value that can be left out: `true`, `false`, `on`, `off`, `1` or `0`.

| Option | Effect |
| --- | --- |
| `ANALYZE` | Runs the query, as [`EXPLAIN ANALYZE`](#explain-analyze) does. |
| `COSTS` | `COSTS OFF` leaves out the estimated rows. |
| `TIMING` | `TIMING OFF` leaves the times of the operators out of an `EXPLAIN ANALYZE`. |
| `SUMMARY` | `SUMMARY OFF` leaves out its total time and the bytes read and written. |
| `FORMAT` | The [output format](#output-formats). |
| `VERBOSE`, `BUFFERS`, `SETTINGS`, `MEMORY`, `WAL`, `SERIALIZE`, `GENERIC_PLAN` | Accepted, so that the statements of tools run. They add nothing to the plan. |

Without the estimates the plan of a query looks the same while its tables grow:

<SqlLogicTest id="analytics/performance/query-plans/options_001" />

The plan has the shape of SereneDB's operators in every format, so a tool that draws the `FORMAT JSON` plans of PostgreSQL can't draw it.

<a id="the-explain-analyze-statement"></a>

## `EXPLAIN ANALYZE`

The plan tells what a query will do, but finding why it is slow usually takes the time each operator spends and the number of rows that passes through it. Put `EXPLAIN ANALYZE` in front of a query to run it and get its plan with these numbers:

<SqlLogicTest id="analytics/performance/query-plans/statement_002" hideResult />

Each operator shows the rows it produced and the time spent in it:

<SqlLogicTest id="analytics/performance/query-plans/analyze_001" />

The time of each operator is its **cumulative** wall-clock time. When several threads run the query in parallel, the operators' times can add up to more than the total time of the query.

The text output leaves out the time of each optimizer and planner step. `EXPLAIN (ANALYZE, FORMAT json)` gives them in its `optimizer`, `planner` and `physical_planner` fields.

`EXPLAIN (ANALYZE false)` shows the plan without running the query, as `EXPLAIN` does.

For reads of several files, such as a set of Parquet files, the output includes the names of the files.

Here is `EXPLAIN ANALYZE` on a join. The output starts with the `Total Time` of the query, followed by the tree of operators with their times and the rows each produced (the times change from run to run):

<SqlLogicTest id="analytics/performance/query-plans/analyze_002" />

With `EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF)` the output of a query stays the same from run to run.

<a id="the-format-option"></a>
<a id="see-also"></a>

## Output formats

`EXPLAIN (FORMAT name)` and `EXPLAIN (ANALYZE, FORMAT name)` choose how the plan is written:

- `text`: the default, a tree of boxes drawn with text characters;
- `compact`: one operator per line, with its properties after it and its filter trees indented below it; a value that holds a `;`, a brace or a double quote is written in double quotes. Programs and AI agents that read plans parse it easily;
- `json` and `yaml`: the plan as a JSON or YAML document;
- `html`: an HTML page, which [treeflex](https://www.jsdelivr.com/package/npm/treeflex) can draw;
- `graphviz`: a DOT graph for [Graphviz](https://graphviz.org/);
- `mermaid`: a [Mermaid](https://mermaid.js.org/) flowchart.

A filter in the `compact` format:

<SqlLogicTest id="analytics/performance/query-plans/example_006" />

The `html` format:

<SqlLogicTest id="analytics/performance/query-plans/profiling_001" />

Over the PostgreSQL protocol, `EXPLAIN` returns a single column, `QUERY PLAN`, as PostgreSQL does. A `text` or `compact` plan comes back as one row per line. The other formats come back as one row per plan holding the whole document, so a client can parse a `json` plan as it arrives.

`EXPLAIN (SQL)` returns the optimized logical plan as a SQL query with the same result, or fails with `EXPLAIN (SQL) cannot render ...` when the plan holds something it can't write. Optimizations without a SQL form don't show in it: a condition that an index answers stays a condition. A built-in table function keeps its schema there, as in `pg_catalog.range(...)`, so a table macro of the same name earlier on the search path doesn't replace it.

For a cast to an aggregate state such as `count(*) EXPORT_STATE`, `EXPLAIN (SQL)` can write the cast as a call to `to_aggregate_state`. The resulting query can still combine or finalize the state.

<a id="pragmas"></a>

## Profiling settings

Profiling records the plan and metrics of every query a session runs, without changing the queries. These settings turn it on and choose what it records. Change them with `SET`, and go back to the default with `RESET` followed by the setting's name. [Profiling](../../reference/settings.md#profiling) on the settings page has more on each.

| Setting | Description | Default | Options |
| --- | --- | --- | --- |
| [`enable_profiling`](../../reference/settings.md#enable-profiling) | Turn on profiling | `query_tree` | `query_tree`, `json`, `query_tree_optimizer`, `no_output` |
| [`profiling_coverage`](../../reference/settings.md#profiling-coverage) | Choose the statements to profile | `SELECT` | `SELECT`, `ALL` |
| [`profiling_output`](../../reference/settings.md#profiling-output) | Write the profiles to a file | The standard error of `serened` | A file path |
| [`tracked_metrics`](../../reference/settings.md#logging-metrics-and-profiling) | Choose the metrics to collect | `[*]` | A list of metric glob patterns, such as `['query.*', 'optimizer.*']` |

[`PRAGMA disable_profiling`](../../reference/settings.md#disable-profiling) turns profiling off, and `PRAGMA enable_profiling` turns it on without naming a format. `PRAGMA disable_profile` and `PRAGMA enable_profile` are the same statements under shorter names.

<a id="table-functions"></a>

## Profiling functions

Two functions set up profiling and turn it off, each in one call instead of several settings.

### `enable_profiling()`

`enable_profiling()` turns profiling on with the options you pass:

<SqlLogicTest id="analytics/performance/query-plans/profiling_002" />

| Parameter | Type | Description |
| --- | --- | --- |
| `metrics` | `LIST`, `STRUCT` or JSON | The metrics to collect |
| `save_location` | `VARCHAR` | The file to write the profiles to |
| `coverage` | `VARCHAR` | The statements to profile: `'select'` or `'all'` |
| `format` | `VARCHAR` | The output format: `'query_tree'`, `'json'`, `'query_tree_optimizer'` or `'no_output'` |

Every parameter is optional and passed by name. The metrics can also be passed alone, without a name:

<SqlLogicTest id="analytics/performance/query-plans/profiling_003" />

### `disable_profiling()`

`disable_profiling()` turns profiling off:

<SqlLogicTest id="analytics/performance/query-plans/profiling_004" />

<a id="detailed-profiling"></a>

## Metrics

Each metric can be collected or left out on its own: `tracked_metrics` takes glob patterns of the metric names. `sdb_available_metrics()` lists every metric with its type and meaning, here those of the whole query:

<SqlLogicTest id="analytics/performance/query-plans/metrics" />

Every profile also holds the time of each phase before the query runs: the planner, every optimizer and the physical planner. These timings belong to the query as a whole, so they appear only at its root, such as the top-level `optimizer`, `planner` and `physical_planner` fields of a `json` profile. Like the other metrics, each of them can be turned off on its own, such as with a pattern that leaves out `optimizer.*`.

## Search queries

A full-text or vector search runs as a scan of an inverted index. `EXPLAIN` names that scan `IRESEARCH_SCAN`. `EXPLAIN ANALYZE` names every scan `TABLE_SCAN` and shows what the index did in sections of the search's scan, which [Inverted index scans](#inverted-index-scans) describes line by line.

These lines show where a slow search spends its time:

| The profile shows | What it means | What helps |
|---|---|---|
| A ranked query with a `TOP_N` above the scan, or with `Rows` under `Index Filter Execute` close to the `Estimated Matches` of its filter | The index scored every match | The query shape and filters that [WAND pruning](../../search/relevance.md#top-k-queries-and-wand-pruning) needs. A column ranked by `BM25` with `b` above 0 also needs `norm` in its [dictionary](../../search/text-analysis.md#token-positions-and-feature-flags) |
| A `Column Filter` whose `Rows Removed` is close to its `Rows` | A condition the index can't answer is checked on each row the index returns, and in a vector search on every row | Index the column the condition reads: a comparison, a range or a match on an indexed column joins the `Index Filter` |
| `Posting Lists` in the thousands under a prefix, a pattern or a fuzzy match | The filter reads one list for each word it matches, in each segment | A longer prefix or a smaller edit distance |
| A vector search with `Exact: brute force over the stored vectors` on its scan | The distance of every stored vector was computed | The [query shape the index serves](../../search/vector-tuning.md#query-shape) |

An `hnsw` index finds the nearest vectors while the scan chooses its plan, so most of the search's time shows under the plan's `Plan` line.

## Inverted index scans

In `EXPLAIN ANALYZE` and in the profiling output, a scan over an inverted index shows what the index did in sections of the scan's own box, and the box's time covers the whole scan.

<SqlLogicTest id="analytics/performance/query-plans/profiling_005" />

`Index Filter Prepare` is the time the index spends getting ready for the query, summed over threads. A step that takes less than a microsecond shows `0µs`, and a step the query does not need is left out:

| Line | Meaning |
|---|---|
| `Total` | The whole preparation, the filters included |
| `Snapshot` | Opening the index for the query |
| `Segments` | How many index segments the query reads, of how many the index has: a segment none of whose rows can pass the scan's column filters is skipped |
| `Stats` | Gathering the statistics a ranking function needs |

Below these lines is the filter the index ran, drawn as `EXPLAIN` draws the scan's `Index Filter`, with the numbers of each filter: how many posting lists it opened (`Posting Lists`) and how many documents they hold (`Postings`), the index's estimate of the documents it matches (`Estimated Matches`) and the time spent preparing it, such as looking up its terms or expanding a pattern (`Time`; `Total` adds the filters below it). Filters over n-grams, geo shapes or vectors, and filters that match every row, leave `Posting Lists` and `Postings` out. In an `AND`, a filter is prepared only in the segments where the filters before it leave something to match. In the other segments a ranking function still looks up the terms and phrases it scores, because its statistics cover the whole index, but no prefix, range or pattern, which score as a constant. In a vector search, the tree starts with the vector search, with the scan's other index filters below it.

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

## Notation in query plans

In a [hash join](https://en.wikipedia.org/wiki/Hash_join), the left input is the _probe side_ and the right input is the _build side_.

A join operator shows its join type:

- `INNER` for an inner join;
- `LEFT` and `RIGHT` for left and right outer joins;
- `FULL` for a full outer join.

A `LOOKUP_JOIN` reads columns of rows its left input picked — after a `TOP_N`, a `LIMIT` or a `SAMPLE` — from the scan on its right. The right scan is not run as a scan: it reads only the rows the left input produces, and its row count in `EXPLAIN ANALYZE` is the number of rows it read. Its `Key` names the row ids it finds the rows by:

| Scan on the right | `Key` |
|---|---|
| Parquet files | `file_index, file_row_number` |
| CSV and JSON files | `file_index, file_offset`, the byte offset of the row in its file |
| A PostgreSQL table | `ctid` |
| A table, or an inverted index on one | `rowid` |
| An inverted index | `iresearch_pk`, the row's address in the index |
| The source of an inverted index (`INDEX_SOURCE`) | the [row identity](../../search/views.md#row-identity) the index stores, named as its source names it: `rowid` for a table, `ctid` for a PostgreSQL view, `file_index, file_row_number` for a Parquet glob |

A row that is no longer in the source produces no output row. It is used when the `TOP_N`, `LIMIT` or `SAMPLE` keeps at most [`late_materialization_lookup_max_rows`](../../reference/settings.md#query-execution-and-the-optimizer) rows; `SET late_materialization_lookup_max_rows = 0` turns it off, and the plan then joins the scan with itself on the row ids (a `HASH_JOIN`), as long as the limit is at most `late_materialization_max_rows`. Scans of CSV and JSON files and of PostgreSQL tables use it only when the file or the [server](../../integrations/databases/postgresql.md#remote-servers) is remote; a local one is read in one pass. Over an inverted index, two `LOOKUP_JOIN`s can sit one above the other: one reads the columns the index stores, the other reads the remaining columns from the indexed table or view (an `INDEX_SOURCE` on its right, keyed by the row identity the index stores).

A `HASH_GROUP_BY` under an `ORDER BY ... LIMIT` or a plain `LIMIT` keeps only the groups the result can need. Its plan shows which way it does so:

- `Top`: under an `ORDER BY` of its group keys, all of them or some, with a limit plus offset of at most 2048, the aggregate returns the groups of the result itself, in order, and no `TOP_N` sits above it. On one or two threads a larger limit does so as well, unless an aggregate function keeps texts or many values per group, such as `median`, `mode`, `list`, `string_agg` or `min` of a text, or a group key is a nested value or a text whose greatest length is not known, such as the result of a function. It also shows the `Order By` it returns its groups in and, with an `OFFSET`, `Offset`. An `ORDER BY` of only some group keys gets `Group Limit` instead when an aggregate function keeps texts or many values per group, or when a group key is a text and the limit plus offset is above 2048.
- `Group Limit` with the limit plus the offset: the aggregate returns only the groups that can still reach the result, and the `TOP_N` or the `LIMIT` above it picks the result from them. It shows it under a plain `LIMIT`, under an `ORDER BY` of its group keys when the limit plus offset is above 2048 and it does not show `Top`, and under an `ORDER BY` of an aggregate, such as `ORDER BY count(*) DESC`, which may also name group keys and other aggregates, with any limit. When that order starts with `count(*)`, `count(x)`, the `sum` of an integer or decimal column or `max(x)`, descending, or with `min(x)`, ascending, where `x` is a number, a date, a time or a boolean, the aggregate also skips the partial results of groups that cannot reach the limit while it combines those of its threads; a `sum` skips nothing once it meets a negative value. Under a plain `LIMIT` the result may hold any groups: those with the smallest or the largest keys, whichever needs less reading, or the first ones found. Without aggregate functions, as in `SELECT DISTINCT country FROM visits LIMIT 10`, the scan ends as soon as there are enough groups.
- `Top Groups`, next to `Group Limit`, where the aggregate has a choice how to find the most frequent groups: the statement orders its groups by `count(*)` descending and by nothing else, has a limit plus offset of at most 2048, reads one table with at most a `WHERE` on it, and its group keys are columns or expressions over them. `EXPLAIN` shows `chosen while reading`, `EXPLAIN ANALYZE` the way it took, `counted first` or `pruned while combining`. To count first it reads the table twice: first only the columns of the group keys and of the `WHERE`, to find the most frequent keys, then only the rows of those keys, with the columns the aggregate functions need. The scan then shows only the rows of the second read. It counts hashes of the keys, and where too many of the most frequent keys share their hash it reads the whole table once more, which shows as `counted first, then read again`. The first rows of 4 to 16 row groups, spread over the table, decide which way it takes. The aggregate reads the table once when it has fewer than 8 row groups or few groups, when few rows pass the `WHERE`, when nearly all rows belong to frequent groups, or when many of them belong to the groups of the result, whose rows it would read twice. A volatile expression, such as `random()`, keeps a plan from showing it.
- Neither: when the limit plus offset is above 1000000, on one thread above 200000 and on two above 400000, and more than half of the estimated groups, the aggregate computes all its groups. On one thread this begins at two thirds of the groups, and for a plain `LIMIT` on two threads as well. When the table is stored in the order of the group key and the limit plus offset is above 200000, the part of the table that has to be read decides instead: below half of it the aggregate keeps only the groups of the limit, and a plain `LIMIT` that needs more leaves the aggregate all its groups.
- `Having`: under a `HAVING` that compares `count(*)`, `count(x)`, the `sum` of an integer or decimal column or `max(x)` with `>` or `>=` a constant, or `min(x)` with `<` or `<=`, such as `HAVING count(*) > 100000`, the aggregate shows that condition, and while it combines the partial results of its threads it can leave out those of groups that cannot pass it; the `FILTER` above it still decides which groups pass, and a `sum` leaves nothing out once it meets a negative value. It needs one grouping set, no `GROUPING()`, no `DISTINCT` aggregate and no aggregate with its own `ORDER BY`.

The `TOP_N` or the `LIMIT` stays above a `PERFECT_HASH_GROUP_BY`, which the plan picks for integer or date keys with a small range, and above a `PARTITIONED_AGGREGATE`. A `PERFECT_HASH_GROUP_BY` shows `Group Limit` under a plain `LIMIT` and under an `ORDER BY` that starts with a group key, when the group key is a column, a struct field or an integer cast of one (not another expression, such as `hour(ts)`), the input has more rows than the keys have possible values, and the limit is small enough against the estimated groups: about a sixth of them when each has two rows, up to seven eighths when they have many. Without aggregate functions, under a plain `LIMIT`, any limit below the number of possible values does. A query such as `GROUP BY day ORDER BY day DESC LIMIT 7` over a table stored in the order of `day` then reads only the last seven days. A `HASH_GROUP_BY` shows neither `Top` nor `Group Limit` with `ROLLUP`, `CUBE` or more than one grouping set, with `GROUPING()`, with a `HAVING` on an aggregate, with an `ORDER BY` term that is an expression over aggregates, with an operator other than a projection, such as a window or a join, between the aggregate and the `ORDER BY` or `LIMIT`, and when the plan computes `DISTINCT` aggregates of different arguments, or a `DISTINCT` aggregate, `mode`, `histogram` or `entropy` next to other aggregates, in branches it joins on the group keys.

When the plan computes a `DISTINCT` aggregate, `mode`, `histogram` or `entropy` without such branches, it turns `GROUPING()` into a constant, and the aggregate shows `Top` or `Group Limit`. A group key that is or holds an `INTERVAL`, `TIME WITH TIME ZONE`, `BIT` or `VARIANT` shows neither under an `ORDER BY` of it.

A `count(DISTINCT x)` runs as a `HASH_GROUP_BY` on `x` and an aggregate above it that counts the groups. When the aggregate above needs only a part of what a `HASH_GROUP_BY` computes, its plan shows which part it leaves out:

- `Unread Groups`: the group keys nothing above reads. The `HASH_GROUP_BY` groups by them, but returns `NULL` in their place.
- `Counted Groups`: only the number of groups is read, and the key is a boolean, an enum, or a number, a date or a time of at most 8 bytes. The `HASH_GROUP_BY` counts the different values and returns one row for each of them, without the value.

In `EXPLAIN ANALYZE` a scan can return fewer rows than the table has, even without a filter: when nothing above it depends on how often a row repeats, it leaves out rows that repeat earlier ones in all the columns it reads. This happens

- under a `SELECT DISTINCT`, a `GROUP BY` without aggregates, a `UNION`, `EXCEPT` or `INTERSECT` without `ALL`, and aggregates that are all `DISTINCT` or ignore repeated values by themselves: `min`, `max`, `bool_and`, `bool_or`, `bit_and`, `bit_or`, `bitstring_agg` and `approx_count_distinct`;
- in the subquery of an `IN`, `NOT IN`, `EXISTS` or `NOT EXISTS`.

Filters, projections, unions, joins and cross products can sit in between when they call no volatile function such as `random()`, and a CTE when none of its readers depends on how often a row repeats. A `DISTINCT` aggregate beside other aggregates puts such a CTE into the plan, so a `count(*)` among them makes the scan return every row. With a `LIMIT`, sorted or not, or a join such a query skips rows it doesn't need while it runs. An expression in between or a filter of the scan that can fail, such as a division, then usually makes the scan return every row.

How the columns are [stored](../../data/compression.md) decides which repeated rows the scan can find. Where equal rows follow each other and every column it returns is stored as runs (`rle`) or holds one value in the row group, it returns one of them, as long as that is cheaper than returning them all. From a column stored with a dictionary it returns each value once per row group if every other column it returns holds one value there and no row of the row group was updated. It finds no repeats in a row group with deleted rows, unless all the columns hold one value there, and none where a filter keeps only some of the rows, unless that is the only filter and tests the only column the scan returns. With a `TABLESAMPLE` it returns every sampled row.

Where a scan leaves repeated rows out, `rows_scanned` in the JSON output counts every row it covered, also the rows that a filter of the scan rejects.
