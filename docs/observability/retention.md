---
title: "Telemetry retention: delete expired data"
sidebar_label: Retention
description: "Delete expired telemetry on a schedule: jobs for the OpenTelemetry tables and a cold table on S3, and an S3 lifecycle rule for Parquet files."
split: headings
sidebar_position: 4
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Each tier keeps its rows until they are deleted. A [job](../reference/sql/statements/create-job.md) deletes the expired rows of a table, and an S3 lifecycle rule deletes expired Parquet files.

## The OpenTelemetry tables

The tables keep every row until it is deleted. A job that deletes old rows on a schedule keeps each table to a [retention period](../reference/sql/statements/delete.md#retention) of its own:

<SqlLogicTest id="observability/retention/opentelemetry_tables" hideResult />

Telemetry arrives in roughly time order, so the rows a job deletes are mostly consecutive. The space a delete takes in the write-ahead log (WAL) grows with the number of such stretches of rows, however many rows each stretch holds.

With a [cold tier](./hot-and-cold-data.md), the job that moves rows to it also deletes them from the OpenTelemetry table, so that table needs no job of its own.

## A cold table

A job deletes the expired rows of a [cold table](./hot-and-cold-data.md#cold-data-in-a-table-on-s3) the same way. This one keeps 90 days, and runs every day at 02:00 UTC, an hour after the job that moves rows into the table:

<SqlLogicTest id="observability/retention/cold_table" hideResult />

## Parquet files

`DELETE` removes rows from tables only: on a view over the [Parquet files of an archive](./hot-and-cold-data.md#cold-data-in-parquet-files-on-s3), it fails with `Can only delete from base table`. Delete expired files with an S3 lifecycle rule on the archive's prefix, which deletes each file a set number of days after it was written. The job writes the files of a day once its rows are 7 days old, so a rule of 358 days keeps the rows of each day about a year in total.

Give the rule the archive's prefix only, ending in a slash, as `otel_logs/`: S3 matches a prefix as plain text, so `otel_logs` would also match `otel_logs_cold/`. A rule that covers the location of a tablespace deletes the files of the tables and indexes in it.
