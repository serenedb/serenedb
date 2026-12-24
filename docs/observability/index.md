---
title: "Observability: store and query telemetry"
sidebar_label: Observability
description: "Store OpenTelemetry logs, traces and metrics in SereneDB, search and query them with SQL, and move older telemetry to S3."
split: page
---

SereneDB stores logs, traces and metrics in tables, and the same tables answer full-text search and SQL.

- Applications send telemetry over OTLP/HTTP, directly or through an [OpenTelemetry Collector](./opentelemetry-collector.md), and SereneDB writes it to the [OpenTelemetry tables](./opentelemetry.md).
- An inverted index on each table serves full-text search on log bodies and filters on columns such as `service_name`. The same tables answer SQL queries, such as those for latency percentiles and error rates.
- [Grafana](../integrations/grafana.md) draws dashboards from the tables through its PostgreSQL data source.

[Log analysis in SQL](https://serenedb.com/use-cases/log-analysis) shows how to search log messages and group them by their fields in one query.

## Tiers

A job moves the rows older than a few days from the hot tier to a cold one every day:

| Tier | Where the rows are | How to search them |
|---|---|---|
| Hot | the OpenTelemetry tables, on the server's disk | their inverted indexes |
| Cold, in SereneDB | a second table, in a tablespace on S3 | its own inverted index |
| Cold, as Parquet | Parquet files on S3, a folder for each day | `ILIKE`, or an inverted index created when needed |

[Hot and cold data](./hot-and-cold-data.md) shows how to set up both cold tiers, and [Retention](./retention.md) how to delete the rows of each tier once they expire.
