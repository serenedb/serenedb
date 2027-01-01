---
redirect_from:
    - /docs/cookbook/performance/how_to_tune_workloads
    - /docs/cookbook/performance/join_operations
    - /docs/cookbook/performance/my_workload_is_slow
    - /docs/guides/performance/how-to-tune-workloads
    - /docs/guides/performance/how_to_tune_workloads
    - /docs/preview/guides/performance/how_to_tune_workloads
    - /docs/stable/guides/performance/how_to_tune_workloads
    - /docs/guides/performance/join_operations
    - /docs/preview/guides/performance/join_operations
    - /docs/stable/guides/performance/join_operations
    - /docs/guides/performance/my-workload-is-slow
    - /docs/guides/performance/my_workload_is_slow
    - /docs/preview/guides/performance/my_workload_is_slow
    - /docs/stable/guides/performance/my_workload_is_slow
title: Tune query performance
description: "Find why a workload is slow and tune threads, spilling to disk, filter order, join order and remote file reads to speed it up."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

This page starts with a checklist for a slow workload, then covers the settings and query patterns that change how fast SereneDB runs it. The other pages of this section go deeper: [Schema and indexes](./schema-and-indexes.md#types), [Memory](./memory.md#memory), [Query plans and profiling](./query-plans.md#explain) and [File formats](./file-formats.md#handling-parquet-files).

## My workload is slow

If a workload runs slower than you expect, go through these checks. Each links to more detail.

1. Is there enough memory? SereneDB works best with [1 to 4 GB of memory per thread](./memory.md#memory).
1. Does the system overcommit memory, so that the operating system swaps? Try _lowering_ the memory SereneDB may use from its [default](../../reference/settings.md#memory-limit) with `SET GLOBAL memory_limit = '...';`. It sounds backwards, but it can make queries faster, especially when other processes take more of the machine's memory than the default leaves them.
1. Is the disk fast? On network disks, such as cloud block storage, write-heavy workloads and [queries larger than memory](#spilling-to-disk) slow down. In the cloud, use disks attached to the instance (NVMe SSDs) for such workloads.
1. Do the tables have keys (primary keys, unique constraints and the like) or indexes? If the data doesn't need them, [leave them out](./schema-and-indexes.md#constraints): loads and updates get faster.
1. Do the columns have the right types? For example, [store date and time values as `TIMESTAMP`](./schema-and-indexes.md#types).
1. Do queries read Parquet files? Check that their [row groups hold 100,000 to 1,000,000 rows](./file-formats.md#the-effect-of-row-group-sizes) and that each file is 100 MB to 10 GB.
1. Does the query plan look right? Study it with [`EXPLAIN`](#profiling), and find the slow operators with [`EXPLAIN ANALYZE`](./query-plans.md#explain-analyze).
1. Does the workload [run in parallel](#parallelism-multi-core-processing)? Watch the CPU cores with `htop` or the task manager of the operating system.
1. Does SereneDB start too many threads? Try [fewer threads](#too-many-threads).

If you know of another common problem, click the _Report content issue_ link below and describe it along with its workaround.

## The `preserve_insertion_order` option

An import or export of Parquet or CSV data much larger than the available memory can fail with an out-of-memory error:

```console
Error: failed to allocate data of size ... (.../... used)
```

If it does, check that the [`preserve_insertion_order` setting](../../reference/settings.md) is `false`, its default:

<SqlLogicTest id="analytics/performance/index/example_001" />

With `false`, SereneDB may return the rows of a query without `ORDER BY` in any order, which can lower the memory it needs. With `true`, such a query can also take longer when it returns hundreds of megabytes.

## Filter conditions that can fail

SereneDB checks the conditions joined by `AND` one after another, and a row that one condition rejects never reaches the next, so it checks the cheapest conditions first. Many conditions can raise an error while the query runs, though: arithmetic, which fails on overflow, a cast that can overflow (such as `BIGINT` to `SMALLINT`), `error()`, or a call to an external service. Moving one of those changes the rows it sees, and so whether the query fails. The `filter_reorder` setting decides how far conditions may move around the ones that can fail:

| Value | What moves |
|---|---|
| `never` | Nothing moves, even when no condition can fail. |
| `safe` | Conditions that can fail stay where they are; the conditions between them are ordered by cost. Errors are raised exactly as with `never`. |
| `fast` (default) | A condition that cannot fail may also move ahead of the ones that can, but a condition that came before one that can fail stays before it. A row that such a moved condition rejects never reaches the condition that can fail, so an error it would have raised on that row is skipped. |
| `always` | Everything is ordered by cost, so a condition that can fail may run before the condition that guards it. |

The order the rules start from is not always the written one: a comparison of a column with a constant that is not pushed into the table scan is checked after the other conditions. With `fast`, the cheap conditions shrink the rows that an expensive condition that can fail runs on. Set `safe` when a query must fail on the rows the written order gives it. In this query the cast to `TINYINT` fails from 128 on. With `fast`, `range < 100` runs first and the query succeeds; with `safe`, the cast runs first and the query fails:

<SqlLogicTest id="analytics/performance/index/filter_reorder" />

PostgreSQL orders conditions by their estimated cost alone, as `always` does, and its documentation suggests a `CASE` expression when the order must hold. To make a condition that can fail see only the rows another condition accepts, whatever the setting, put it in a `CASE` expression. This query succeeds even with `always`:

<SqlLogicTest id="analytics/performance/index/filter_reorder_case" />

The setting applies to the current session, like other `SET` options.

## Parallelism (multi-core processing)

### The effect of row groups on parallelism

SereneDB splits the work of a query by _row groups_, the groups of rows that are stored together. A row group holds 122,880 rows by default. A query starts one thread per row group, so it runs on _k_ threads only when it scans at least _k_ \* 122,880 rows. A thread that has read all its row groups takes over half of the rows that another one has not read yet, if that is worth the trouble and no other work waits for a thread. So at the end of a scan single threads don't keep the others waiting for long. A plain `LIMIT` over a table without a filter starts only the threads its rows need, one per 2,048 rows: `SELECT * FROM t LIMIT 10` runs on one thread. With a filter a scan can't know how many rows it has to read, so it starts a thread per row group, but once the `LIMIT` has its rows, no thread begins another row group. The same goes for `EXISTS` and for a `GROUP BY` or `DISTINCT` with a `LIMIT` that has found enough groups. A scan that [leaves out repeated rows](./query-plans.md#explain-analyze) starts one thread per 2,048 rows it returns, or one per 60 row groups if that is more. It learns how many rows it returns when it reads the table for the first time after a start; that run still uses a thread per row group. So do a scan of a table with deleted rows, and a scan with a filter unless it returns only the column of the filter.

The [`row_group_size` option](../../reference/sql/statements/create-table.md#table-options) of a table, or the `ROW_GROUP_SIZE` of its database, sets its row group size.

The trade-offs of [choosing a `ROW_GROUP_SIZE` for Parquet files](../../data/formats/parquet.md#selecting-a-row_group_size) apply in the same way to SereneDB's own tables.

### Too many threads

In some cases SereneDB starts _too many threads_, such as on machines with HyperThreading, and the extra threads slow queries down. Then cap the number of threads with [`SET threads = X`](../../reference/settings.md#threads).

<a id="how-to-force-a-join-order"></a>

## Join order

SereneDB's optimizer chooses the order of joins by their cost. It estimates the number of rows each operation produces from the statistics of the tables, stored with SereneDB's own tables and in Parquet files. When its choice is wrong for a query, you can force the order.

### Turn off the join order optimizer

To turn off the join order optimizer, set [`disabled_optimizers`](../../reference/settings.md#selectively-disabling-optimizers):

<SqlLogicTest id="analytics/performance/index/join_order_off" />

This turns off both the join order optimizer and the swapping of the two sides of a join. SereneDB then builds a left-deep join tree in the order of the `JOIN` clauses:

<SqlLogicTest id="analytics/performance/index/join_order_query" />

After running the query, turn the optimizers back on:

<SqlLogicTest id="analytics/performance/index/join_order_on" />

### Create temporary tables

Another way to force a join order is to split the query into steps, each of which writes a temporary table:

<SqlLogicTest id="analytics/performance/index/temp_tables" />

Drop the temporary tables when you are done:

<SqlLogicTest id="analytics/performance/index/temp_tables_drop" />

## Larger-than-memory workloads (out-of-core processing)

SereneDB can process data sets larger than the memory of the machine, which is also called _out-of-core processing_. It can also run queries whose intermediate results don't fit in memory. This section covers what that needs, what it covers and where it stops.

### Spilling to disk

A query larger than memory writes part of its data to disk. By default, the server writes it to the `temp` directory of its server directory, and `serenedb shell` writes it to a `.tmp` directory. The [`temp_directory` setting](../../reference/settings.md#temp-directory-for-spilling-data-to-disk) changes the directory:

<SqlLogicTest id="analytics/performance/index/example_003" />

### Blocking operators

Some operators can't return a single row before they have seen the last row of their input. These _blocking operators_ have to keep their whole input, and they use the most memory of all operators. The main ones are:

- _grouping:_ [`GROUP BY`](../../reference/sql/select/index.md#group-by-and-having-clauses)
- _joining:_ [`JOIN`](../../reference/sql/select/joins.md#joins)
- _sorting:_ [`ORDER BY`](../../reference/sql/select/index.md#order-by-limit-and-offset-clauses)
- _windowing:_ [`OVER ... (PARTITION BY ... ORDER BY ...)`](../../reference/sql/functions/window.md)

All of them can process inputs larger than memory.

### Limitations

SereneDB tries to finish every workload, also when it is larger than memory, with these limits:

- A query with several blocking operators can still fail with an out-of-memory error, since the operators compete for the memory.
- Some [aggregate functions](../../reference/sql/functions/aggregates.md), such as `list()` and `string_agg()`, can't write their state to disk.
- [Aggregate functions that sort their input](../../reference/sql/functions/aggregates.md#order-by-clause-in-aggregate-functions) need all of their input before they start. SereneDB can't write some of their complex intermediate states to disk, so on large data sets they can run out of memory.
- The [`PIVOT` statement](../../reference/sql/statements/pivot.md) collects its values with `list()`, so the same limit applies to it.

## Profiling

When a query is slower than expected, study its plan:

- [`EXPLAIN`](./query-plans.md#explain) prints the plan of a query without running it.
- [`EXPLAIN ANALYZE`](./query-plans.md#explain-analyze) runs the query and shows the time each operator takes. Since threads run in parallel, the times of the operators can add up to more than the total time of the query.

The plan often shows the cause of a slow query. Some general advice:

- Prefer hash joins to nested loop joins.
- A scan without a pushed-down filter for a condition that the plan applies later reads data it doesn't need. Try rewriting the query so the filter is pushed into the scan.
- Avoid join orders in which an operator's row count explodes to billions of rows.

## Prepared statements

[Prepared statements](../../reference/sql/prepared-statements.md) speed up a query that runs many times with different parameters. Every execution skips parsing, and a statement that reads only tables and inverted indexes also skips planning while those indexes are unchanged ([Plans](../../reference/sql/prepared-statements.md#plans)). This helps most with small queries, running for less than 100 ms, that run again and again with different parameters.

SereneDB is built to run larger queries less often, more than to run many small queries at once quickly.

## Querying remote files

Each SereneDB thread makes at most one HTTP request at a time when it reads remote files. If a query makes many small requests over the network, a thread pool larger than the number of CPU cores, about 2 to 5 times as many, set with [`SET GLOBAL threads`](../../reference/sql/statements/set.md#threads), can make it faster.

### Avoid reading unnecessary data

In workloads that read remote files, the network is likely the bottleneck, so reading less data helps the most.

A few SQL habits help:

- Avoid `SELECT *` and select only the columns the query uses. SereneDB then downloads only the data it needs.
- Filter remote Parquet files where you can. SereneDB uses the filters to read less of the files.
- [Sort](../../reference/sql/select/index.md#order-by-limit-and-offset-clauses) or [partition](../../data/partitioned-files.md#writing-partitioned-files) the data by the columns queries often filter on, so the filters skip more of it.

[`EXPLAIN ANALYZE`](./query-plans.md#explain-analyze) shows the number of requests and the amount of data a query on remote files transferred.

### Caching

SereneDB caches the data it reads from remote files. A remote file that fits in one request (`external_file_cache_remote_max_block_size`, 4 MiB by default) is fetched whole by its first read, so reads of its other parts make no request. To see what the external file cache holds, run:

<SqlLogicTest id="analytics/performance/index/example_004" />

## Best practices for using connections

Opening a connection takes time, so a client that runs many small queries is faster when it keeps its connection open and reuses it, or uses a [connection pool](../../get-started/connect.md#connection-pools). The data and metadata SereneDB caches in memory belong to the server and stay when clients disconnect.

More connections can run more operations at once, but you rarely need them for speed: SereneDB runs each query on as many threads as it can, though not every query can use them all. Several connections help most when SereneDB is held back by something other than the CPU, such as the speed of the network.
