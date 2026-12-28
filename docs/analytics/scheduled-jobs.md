---
title: Scheduled jobs
description: "Keep a summary table current, delete old rows and archive them to Parquet with jobs that SereneDB runs on a schedule."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A job runs SQL statements on a schedule inside the server, as the role that owns it. This page has recipes for three jobs: one that rolls up new rows into a summary table, one that deletes old rows, and one that archives old rows to Parquet before it deletes them. [`CREATE JOB`](../reference/sql/statements/create-job.md) describes the syntax, the schedules and how a job runs.

## Example tables

The recipes use a table of events and a table that counts them per hour. The primary key of the summary table lets a job replace a count it wrote before:

<SqlLogicTest id="analytics/scheduled-jobs/tables" />

## Roll up new rows

`rollup_events` counts the events of each kind per hour, at five minutes past every hour. Each run counts the rows of the current hour and of the two hours before it, and `ON CONFLICT ... DO UPDATE` replaces the counts that an earlier run wrote for those hours. Add three events, create the job, and run it once right away with `EXECUTE JOB`:

<SqlLogicTest id="analytics/scheduled-jobs/rollup" />

A row that arrives after a run is counted by the next run, which replaces the count of its hour:

<SqlLogicTest id="analytics/scheduled-jobs/rollup_again" />

A run over rows that did not change writes the same counts again, so a run that repeats does no harm. A row that arrives once its hour has left the window of the runs is left out, since no run counts that hour again. A run that falls while the server is down does not run later, so after a long stop, run the job's `INSERT` by hand with a wider window. A wider window in the job itself counts late rows too, and makes each run read more rows.

## Delete old rows

`purge_events` deletes the events older than 90 days, every day at 03:00 UTC. Add two such events and run the job:

<SqlLogicTest id="analytics/scheduled-jobs/retention" />

`EVERY 1 DAY OFFSET 3 HOURS` places the runs on a daily grid in UTC, three hours after midnight. [Schedules](../reference/sql/statements/create-job.md#schedules) lists the other forms, such as `AFTER`, which counts from the end of the previous run.

## Archive old rows to Parquet

To keep the old rows outside the table, copy them to Parquet files in object storage before the job deletes them. `archive_events` does both every day at 02:00 UTC. Here the table holds three events from 2024, and reading the files back shows that the job archived them:

<SqlLogicTest id="analytics/scheduled-jobs/archive" />

The old rows are gone from the table:

<SqlLogicTest id="analytics/scheduled-jobs/archive_left" />

- `BEGIN ISOLATION LEVEL REPEATABLE READ` and `COMMIT` run the `COPY` and the `DELETE` in one transaction, where both see the same rows and the same `now()`. So the `DELETE` removes the rows that the `COPY` wrote, and a row written meanwhile by another transaction waits for the next run. A plain `BEGIN` takes the server's default isolation level: under `READ COMMITTED`, the `DELETE` also removes a row committed after the `COPY` read the table, and that row is lost.
- When the `COPY` fails, the run ends there and the rows stay in the table for the next run. `last_error` in `sdb_jobs()` tells why.
- When the `DELETE` fails, the files that the `COPY` wrote stay, so the next run archives those rows again, into other files.
- `PARTITION_BY (day)` writes a folder for each day, and `APPEND` writes the files of each run beside the files that are there, under new names. [Partitioned files](../data/partitioned-files.md#writing-partitioned-files) describes both options.
- The job writes as its owner. [Who can read and write](../data/object-storage/index.md#who-can-read-and-write) lists what writing to a bucket takes, and a [persistent secret](../data/object-storage/credentials.md#persistent-secrets) holds the bucket's credentials.

## See jobs and their runs

`sdb_jobs()` lists the jobs with their schedules and the outcome of their last runs. A failed run shows `failed` in `last_status` and its error in `last_error`:

<SqlLogicTest id="analytics/scheduled-jobs/jobs" />

`sdb_job_runs()` returns the latest runs of the jobs, each with its outcome and what started it: `schedule`, or `manual` for `EXECUTE JOB`:

<SqlLogicTest id="analytics/scheduled-jobs/runs" />

A restart of the server empties `sdb_job_runs()` and resets the outcomes in `sdb_jobs()`. [Monitoring](../reference/sql/statements/create-job.md#monitoring) lists the columns of both.

## Change or drop a job

`ALTER JOB` suspends and resumes a job. It also changes the schedule or the name of a job, which keeps its counts. After a rename, the earlier runs stay in `sdb_job_runs()` under the old name. Run `purge_events` every six hours, and suspend `rollup_events`:

<SqlLogicTest id="analytics/scheduled-jobs/change" />

`ALTER JOB` cannot change the statements that a job runs. `CREATE OR REPLACE JOB` replaces the whole job, its statements included. It starts the counts and the last outcome in `sdb_jobs()` over, while the earlier runs stay in `sdb_job_runs()`. `DROP JOB` removes a job and stops a run in progress:

<SqlLogicTest id="analytics/scheduled-jobs/drop" />

[Changing a job](../reference/sql/statements/create-job.md#changing-a-job) and [Dropping a job](../reference/sql/statements/create-job.md#dropping-a-job) describe both in full.
