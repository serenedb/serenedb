---
title: Hot and cold data
description: "Keep the last days of telemetry in the OpenTelemetry tables on the server's disk, and move older rows every day to a table on S3 or to Parquet files on S3."
split: headings
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Keep the last days of telemetry in the OpenTelemetry tables on the server's disk, and let a [scheduled job](../analytics/scheduled-jobs.md) move older rows to S3 every day. On S3, the rows go to a table that SereneDB keeps searchable, or to Parquet files.

The examples use `otel_logs`, and the other OpenTelemetry tables work the same way. The table holds four log records from September 2026 and two from the last two days:

<details>
<summary>Sample data</summary>

<SqlLogicTest id="observability/hot-and-cold-data/sample_data" hideResult />

</details>

## Hot data

The [OpenTelemetry tables](./opentelemetry.md#tables) hold the hot data. Every export writes to them, and by default their rows and inverted indexes are in the server directory, on the server's disk, where searches are fastest: see [Choosing the location](../operate/storage.md#choosing-the-location). The jobs on this page keep the last 7 days there.

## Cold data in a table on S3

A [tablespace](../reference/sql/statements/create-tablespace.md) on S3 holds the files of the tables placed in it. Create a persistent secret for the bucket first, as [Object store credentials](../operate/storage.md#object-store-credentials) shows. Only a superuser can create a tablespace:

<SqlLogicTest id="observability/hot-and-cold-data/tablespace" />

A table can't move to another tablespace: `ALTER TABLE ... SET TABLESPACE` fails with `SET TABLESPACE is not supported`. So the cold rows go to a second table, `otel_logs_cold`, created in the tablespace with the columns of `otel_logs` and its `optimize_top_k`, so a top-k search of the cold rows skips what can't make the top. Its inverted index covers the same columns as the index of `otel_logs`, and it is stored with the table, in the tablespace:

<SqlLogicTest id="observability/hot-and-cold-data/cold_table" />

A job moves the rows older than 7 days every day at 01:00 UTC. `BEGIN ISOLATION LEVEL REPEATABLE READ` and `COMMIT` run the `INSERT` and the `DELETE` in one transaction, where both see the same rows and the same `now()`, so the job deletes the rows it copied. A plain `BEGIN` takes the server's default isolation level: under `READ COMMITTED`, the `DELETE` also removes a row committed after the `INSERT` read the table, and that row is lost. `EXECUTE JOB` runs it once, and it moves the four records of September:

<SqlLogicTest id="observability/hot-and-cold-data/move_job" />

A view over both tables searches the hot and the cold rows in one query. Its `tier` column tells which table a row comes from:

<SqlLogicTest id="observability/hot-and-cold-data/union_view" />

Each table answers the search with its own inverted index, and `EXPLAIN` shows an `IRESEARCH_SCAN` with an `Index Filter` for each:

<SqlLogicTest id="observability/hot-and-cold-data/union_plan" />

Every read of the cold table that misses the cache is a request to S3. [Caching](../operate/storage.md#caching) describes the cache, and [Requests](../operate/storage.md#requests) lists the requests a table on S3 sends.

## Cold data in Parquet files on S3

A job can write the old rows to Parquet files instead, in a folder for each day, and delete them from the table. `PARTITION_BY (day)` writes the folders, and `APPEND` adds the files of each run beside the files already there. Reading the files back shows the four records of September:

<SqlLogicTest id="observability/hot-and-cold-data/parquet_job" />

[Archive old rows to Parquet](../analytics/scheduled-jobs.md#archive-old-rows-to-parquet) explains what a failed run leaves behind, and [Partitioned files](../data/partitioned-files.md#writing-partitioned-files) describes the folders.

A filter on `day` reads only the files of that day, and `EXPLAIN` counts the files it reads under `Scanning Files`:

<SqlLogicTest id="observability/hot-and-cold-data/parquet_day" />

`ILIKE` matches text in the files without an index, reading the `body` of every file the query scans:

<SqlLogicTest id="observability/hot-and-cold-data/parquet_ilike" />

`@@` needs an inverted index, so it fails on a view over the files:

<SqlLogicTest id="observability/hot-and-cold-data/archive_view" />

To search the files, create an [inverted index on the view](../search/files-and-data-lakes.md) and query it by the index's name. The index can go in a tablespace too:

<SqlLogicTest id="observability/hot-and-cold-data/archive_index" />

The index holds the files that were there when it was built. After the job archives another day, `REINDEX INDEX` adds its files:

<SqlLogicTest id="observability/hot-and-cold-data/archive_reindex" />

Drop the index with `DROP INDEX otel_logs_archive_idx` when the search is done, and the files stay. [Refreshing the index](../search/views.md#refreshing-the-index) describes how `REINDEX` refreshes an index over files.

## Choosing a cold tier

- A table on S3 is searchable with `@@` as soon as the job's transaction commits, and `DELETE` removes its expired rows, as [Retention](./retention.md#a-cold-table) shows.
- Parquet files take less space than a table with an inverted index, and other tools read them. `ILIKE` reads them as they are, and `@@` needs an index built over the files first.
