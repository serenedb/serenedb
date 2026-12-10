---
title: OpenTelemetry Collector
description: "Set up an OpenTelemetry Collector to send logs, traces and metrics to SereneDB over OTLP/HTTP, and check that they arrive."
sidebar_position: 8
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# OpenTelemetry Collector

The [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/) sends logs, traces and metrics to SereneDB with its OTLP/HTTP exporter, `otlp_http`. SereneDB stores them in SQL tables: see [OpenTelemetry](../data_import_and_export/opentelemetry.md) for the tables, their schema and queries over them.

SereneDB receives OTLP over HTTP only, so the collector's gRPC exporter cannot send to it.

## Enable the OTLP endpoint

Start SereneDB with an HTTP listener that serves the `otel` API:

```bash
serened ./data --listen 'postgres://0.0.0.0:7890,http://0.0.0.0:4318?api=otel'
```

`--listen` takes every endpoint in one comma-separated value, so keep the PostgreSQL endpoint in it.

The listener answers `POST` requests on `/v1/logs`, `/v1/traces` and `/v1/metrics`, the default OTLP/HTTP paths. Port 4318 is the default OTLP/HTTP port, and any free port works. A collector on the same host receives OTLP on port 4318 too, so give one of them another port.

At startup, the listener creates the tables that are missing, in the `public` schema of the `postgres` database. [Receiving OTLP over HTTP](../data_import_and_export/opentelemetry.md#receiving-otlp-over-http) shows how to put them in another database or schema.

## Create a role for the collector

With `Basic` authentication, the collector logs in to SereneDB as a role. Give it a role of its own that may insert into the OpenTelemetry tables:

<SqlLogicTest id="integrations/opentelemetry-collector/collector_role" />

An export runs as this role, so the role needs `INSERT` on every table the export writes to. Without it, a role with other privileges on the table gets `403`. A role with no privilege on the table gets `503`, as if the table were missing.

Run the statements in the listener's database. With `schema=` on the listener, also grant `USAGE` on that schema, and name the tables with it, as in `otel.otel_logs`.

## Configure the collector

This configuration receives OTLP from applications and sends logs, traces and metrics to SereneDB:

```yaml
extensions:
  basic_auth/serenedb:
    client_auth:
      username: otel_collector
      password: ${env:SERENEDB_PASSWORD}

receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318

processors:
  memory_limiter:
    check_interval: 1s
    limit_percentage: 80
    spike_limit_percentage: 15

exporters:
  otlp_http/serenedb:
    endpoint: http://serenedb:4318
    auth:
      authenticator: basic_auth/serenedb
    sending_queue:
      num_consumers: 16
      batch:
        flush_timeout: 5s
        min_size: 50000
        max_size: 100000
        sizer: items

service:
  extensions: [basic_auth/serenedb]
  pipelines:
    logs:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [otlp_http/serenedb]
    traces:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [otlp_http/serenedb]
    metrics:
      receivers: [otlp]
      processors: [memory_limiter]
      exporters: [otlp_http/serenedb]
```

- `otlp` receives OTLP from applications on every interface, over gRPC on port 4317 and over HTTP on port 4318.
- `memory_limiter` makes the collector refuse data while it is short of memory. Keep it first when you add processors.
- `otlp_http/serenedb` sends to the SereneDB listener at `endpoint` and merges the data into large exports, as [Batching](#batching) describes.
- `basic_auth/serenedb` logs in as `otel_collector`, with the password from the `SERENEDB_PASSWORD` environment variable. [Authentication](#authentication) describes the other ways to log in.
- Each pipeline, one per signal, passes data from the receiver through the processor to the exporter.

The exporter adds `/v1/logs`, `/v1/traces` or `/v1/metrics` to `endpoint`. So `endpoint` holds only the scheme, host and port. With a path, such as `http://serenedb:4318/otlp`, the exporter sends to `/otlp/v1/logs`, which SereneDB answers with `404`. To set the full URL of one signal, use `logs_endpoint`, `traces_endpoint` or `metrics_endpoint`.

Collector releases before v0.144.0 name the exporter `otlphttp`, and releases before v0.166.0 name the extension `basicauth`.

## Check that data arrives

Once the collector runs, count the rows of each table, in the listener's database and as a role that may read the tables:

<SqlLogicTest id="integrations/opentelemetry-collector/check_arrival" />

A table the collector sends nothing to has no rows, and its `newest` is `NULL`. When the counts stay at zero, the collector's log shows why its exports fail: see [Errors and retries](#errors-and-retries).

## Authentication

Every request needs an `Authorization` header, from the local machine too. A request without one, or with credentials that fail, gets `401`.

`Basic` takes a role and its password. The server's [client authentication rules](../security/client_authentication.md) decide the login as they decide a `psql` login, and with the default rules the collector's role logs in with its password. Over HTTP, the rule must use `trust`, `cert` or a password method, or the login fails with `401`.

The `basic_auth` extension is part of the contrib and k8s distributions of the collector. A collector without it, such as the core distribution, sends the header with the exporter's `headers`: `Basic` followed by the base64 encoding of `otel_collector:<password>`.

`Bearer` and `ApiKey` need no role: a request with them acts as the `postgres` superuser. For `Bearer`, start the server with `--auth_bearer_token=<token>`, and send the token with `headers`:

```yaml
exporters:
  otlp_http/serenedb:
    endpoint: http://serenedb:4318
    headers:
      Authorization: "Bearer ${env:SERENEDB_TOKEN}"
```

For `ApiKey`, start the server with `--auth_api_key=<id>:<key>`, and send `ApiKey` followed by the base64 encoding of `<id>:<key>`.

These headers carry the password, token or key readable to anyone on the network, so expose the listener only over `https://` or on a trusted network. An `https://` listener takes its certificate from `--tls_cert` and `--tls_key`. Point the exporter at it, with the CA that signed the certificate:

```yaml
exporters:
  otlp_http/serenedb:
    endpoint: https://serenedb:4318
    tls:
      ca_file: /etc/otelcol/serenedb-ca.pem
```

## Batching

SereneDB stores each export in one transaction, and its [batching guidance](../data_import_and_export/opentelemetry.md#batching) recommends few large exports. The `batch` section of the exporter's `sending_queue` merges the incoming data into such exports:

- `min_size`: the exporter sends a batch once it holds this many items, 50000 in the example.
- `flush_timeout`: the exporter sends a smaller batch once this time has passed, 5 seconds in the example.
- `max_size`: the exporter splits a larger batch, at 100000 items in the example.
- `sizer: items`: the sizes count log records, spans and metric data points.

Older configurations batch with the `batch` processor, which collector v0.167.0 deprecates. Its `send_batch_size`, `send_batch_max_size` and `timeout` correspond to `min_size`, `max_size` and `flush_timeout`. With it, the example's batches are `send_batch_size: 50000`, `send_batch_max_size: 100000` and `timeout: 5s`.

A request is at most 100 MiB, also after decompression. A larger one gets `413`, which the collector does not retry. With large records, lower `max_size`, or set `sizer: bytes`, under which `min_size` and `max_size` count bytes of serialized data. Sizing by bytes costs the collector more work.

`num_consumers` sets how many exports the exporter sends at once, 10 by default. The batching guidance recommends about as many as the server has CPU cores, and the example is for 16 cores.

## Encoding and compression

The exporter sends protobuf by default (`encoding: proto`), and `encoding: json` sends JSON. SereneDB accepts both.

When the data of an export cannot be stored, such as when a table is missing, SereneDB answers with a message in the encoding of the request. The collector logs that message only from a protobuf answer, so with `encoding: json` its log shows only the status code.

The exporter compresses requests with `gzip` by default. SereneDB accepts these `compression` values:

- `gzip`
- `zstd`
- `deflate`
- `snappy`
- `lz4`
- `none`, which sends requests uncompressed

SereneDB answers `415` to `zlib` and `x-snappy-framed`, and the collector drops those exports. [HTTP Compression](../configuration/http_compression.md) lists the codings SereneDB decodes.

## Errors and retries

The collector retries an export only after `503` from SereneDB, and drops it after any other error status:

| Status | Cause |
|---|---|
| `400` | The payload cannot be decoded, its compressed body is corrupt, or a table rejects its rows. |
| `401` | The `Authorization` header is missing, or the login fails. |
| `403` | The role lacks `INSERT` on a table the export writes to. |
| `404` | The URL is not one the listener serves, such as an `endpoint` with a path. |
| `413` | The body is over 100 MiB, as sent or after decompression. |
| `415` | The `compression` is `zlib` or `x-snappy-framed`. |
| `500` | Another server error. |
| `503` | One of the conditions below. |

SereneDB answers `503` when:

- A table the export writes to is missing, or does not have the columns SereneDB expects.
- The role has no privilege on such a table, or may not connect to the listener's database.
- A transient condition stops the write, such as a transaction conflict, a lack of memory or a shutdown.
- The connection limit is reached: `--max_connections`, or `max_connections=` on the listener.

The collector retries after 5 seconds, then waits longer between retries, up to 30 seconds. It drops the export once it has tried for 5 minutes. `retry_on_failure` sets these times. The collector also retries after a connection error, and when `timeout`, 30 seconds by default, passes without an answer.

SereneDB stores each export in one transaction. An export it answers with an error stores nothing, so its retry adds no duplicate rows. An export that times out may still be stored, and its retry then stores the data again.

While the exporter retries, incoming data waits in its queue, which holds 1000 requests by default (`sending_queue.queue_size`). While the queue is full, the exporter rejects incoming data.

The collector logs a dropped export as `Exporting failed. Dropping data.`, with the status code.
