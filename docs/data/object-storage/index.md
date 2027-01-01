---
redirect_from:
    - /docs/cookbook/network_cloud_storage/s3_import
    - /docs/cookbook/network_cloud_storage/s3_export
    - /docs/cookbook/network_cloud_storage/s3_express_one
    - /docs/cookbook/network_cloud_storage/cloudflare_r2_import
    - /docs/cookbook/network_cloud_storage/tigris_import
    - /docs/cookbook/network_cloud_storage/fastly_object_storage_import
    - /docs/guides/import/s3_import
    - /docs/guides/network_cloud_storage/s3_import
    - /docs/preview/guides/network_cloud_storage/s3_import
    - /docs/stable/guides/network_cloud_storage/s3_import
    - /docs/guides/import/s3_export
    - /docs/guides/network_cloud_storage/s3_export
    - /docs/preview/guides/network_cloud_storage/s3_export
    - /docs/stable/guides/network_cloud_storage/s3_export
    - /docs/guides/import/s3_express_one
    - /docs/guides/network_cloud_storage/s3_express_one
    - /docs/preview/guides/network_cloud_storage/s3_express_one
    - /docs/stable/guides/network_cloud_storage/s3_express_one
    - /docs/guides/import/cloudflare_r2_import
    - /docs/guides/network_cloud_storage/cloudflare_r2_import
    - /docs/preview/guides/network_cloud_storage/cloudflare_r2_import
    - /docs/stable/guides/network_cloud_storage/cloudflare_r2_import
    - /docs/guides/import/fastly_object_storage_import
    - /docs/guides/network_cloud_storage/fastly_object_storage_import
    - /docs/preview/guides/network_cloud_storage/fastly_object_storage_import
    - /docs/stable/guides/network_cloud_storage/fastly_object_storage_import
    - /docs/cookbook/network_cloud_storage/duckdb_over_https_or_s3
title: "Query S3, R2 and MinIO files with SQL"
sidebar_label: S3 and S3-compatible storage
description: "Read and write Parquet, CSV and JSON in Amazon S3, Cloudflare R2, MinIO or Tigris: create a secret, then use s3:// paths in SQL and COPY."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB reads and writes files in Amazon S3 and in other storage services with an S3-compatible API. Create a secret with your access key, then use `s3://` paths in queries:

<SqlLogicTest id="data/object-storage/index_s3/first_query" />

`PERSISTENT` makes the secret serve every session and [view](#query-files-through-a-view), and keeps it across restarts. Without it, a secret serves only the session that created it: see [Temporary and persistent secrets](./credentials.md#persistent-secrets).

The examples on this page use a bucket with two files of orders, `orders/2025-01.parquet` and `orders/2025-02.parquet`, and a `cities.csv` file.

<a id="google-cloud-storage-gcs-and-cloudflare-r2"></a>

[Google Cloud Storage](./google-cloud-storage.md), [Azure Blob Storage](./azure.md) and [files over HTTP](./http.md) have pages of their own.

<a id="querying"></a>

## Read files

`read_parquet`, `read_csv` and `read_json` take `s3://` paths. A pattern such as `*` reads many files at once, and files of different formats join in one query:

<SqlLogicTest id="data/object-storage/index_s3/join_csv" />

A path to a CSV, JSON or Parquet file can also take the place of a table name:

<SqlLogicTest id="data/object-storage/index_s3/path_in_from" />

`glob` lists the files that a pattern matches:

<SqlLogicTest id="data/object-storage/index_s3/glob" />

[Reading multiple files](../many-files.md) covers patterns and files with different columns.

An `s3` secret without `SCOPE` also serves `s3a://` and `s3n://` paths, which work like `s3://` paths.

### Load files into a table

`CREATE TABLE ... AS` copies files into a table, and `COPY ... FROM` adds a file to a table:

<SqlLogicTest id="data/object-storage/index_s3/load" />

### Query files through a view

A view reads the files each time a query uses it, so files added to the bucket later appear in the next query. It finds only persistent secrets, since other sessions can use it too:

<SqlLogicTest id="data/object-storage/index_s3/view" />

To search the files with an index, without loading them into a table, see [Indexing external data](../../search/files-and-data-lakes.md).

## Write files

`COPY ... TO` writes a table or a query result to an `s3://` path. A path to a Parquet file can then be used in place of a table:

<SqlLogicTest id="data/object-storage/index_s3/copy_to" />

- Writing to a path that holds a file replaces that file.
- A `COPY` to one file that fails leaves the path as it was.
- A file can be up to 80 GB. The `s3_uploader_max_filesize` setting changes this limit.

`PARTITION_BY` writes one folder per value of the partition columns. When the target folder already holds files, the `COPY` fails unless an option allows it, for example:

- `OVERWRITE` deletes the files in the folder first.
- `APPEND` adds files beside the ones that are there.

[Partitioned writes](../partitioned-files.md) has the details.

## Amazon S3 {#credentials-and-configuration}

The first example on this page creates an `s3` secret for Amazon S3. The secret's `REGION` selects the endpoint `s3.⟨region⟩.amazonaws.com`, and a secret without `REGION` uses `us-east-1`.

When a bucket is in another region, SereneDB finds the bucket's region and sends the request again. Set `REGION` to the bucket's region to save that extra request.

Public buckets need no secret.

[AWS credentials](./credentials.md) helps you choose between the kinds of keys. A server that runs on AWS can also sign requests with the credentials of its environment, such as those of an EC2 instance: see [The server's own credentials](./credentials.md#the-servers-own-credentials).

### Temporary credentials

Temporary credentials, for example from AWS STS, come with a session token. Put it in `SESSION_TOKEN`:

<SqlLogicTest id="data/object-storage/index/aws_session_token" />

The server does not renew them: when they expire, create the secret again with fresh ones.

A secret with `PROVIDER credential_chain` finds the credentials itself, from the server's environment, an AWS profile, SSO, a `credential_process` or a role to assume, and fetches them again before they expire. [Credential chain](./credentials.md#credential-chain) lists its options:

<SqlLogicTest id="data/object-storage/index/credential_chain" />

### Requester pays and encryption

- `REQUESTER_PAYS true` reads from buckets whose owner charges the reader for requests.
- `KMS_KEY_ID` encrypts the files SereneDB writes with that AWS KMS key.
- `SSE_C_KEY` encrypts written files and decrypts read files with a key you supply: 256 bits, encoded in base64. It works only over HTTPS, and not together with `KMS_KEY_ID`.

### S3 Express One Zone

[S3 Express One Zone](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-one-zone.html) is a fast Amazon S3 storage class, which AWS [announced](https://aws.amazon.com/about-aws/whats-new/2023/11/amazon-s3-express-one-zone-storage-class/) in 2023. It keeps the data of a directory bucket in one availability zone.

A directory bucket has the endpoint of its availability zone, `s3express-⟨zone ID⟩.⟨region⟩.amazonaws.com`. The zone ID, such as `use1-az5`, is part of the bucket name.

Give a secret that endpoint, and a `SCOPE` with the bucket so that other buckets keep their usual endpoint:

<SqlLogicTest id="data/object-storage/index/express_secret" />

Then query the bucket like any other, as in `SELECT * FROM 's3://⟨my-bucket⟩--⟨use1-az5⟩--x-s3/⟨file⟩.parquet'`.

<a id="instance-location"></a>

Requests are fastest from a server in the same availability zone as the bucket. AWS maps zone names such as `us-east-1f` to zone IDs differently in each account. The AWS CLI shows the zone ID of a zone name in your account:

```bash
aws ec2 describe-availability-zones --output json \
    | jq -r '.AvailabilityZones[] | select(.ZoneName == "us-east-1f") | .ZoneId'
```

```text
use1-az5
```

It also shows the zone name of a zone ID:

```bash
aws ec2 describe-availability-zones --output json \
    | jq -r '.AvailabilityZones[] | select(.ZoneId == "use1-az5") | .ZoneName'
```

```text
us-east-1f
```

<a id="performance"></a>

To compare how fast servers in different places read a bucket, time the same query on each. [`EXPLAIN ANALYZE`](../../analytics/performance/query-plans.md#explain-analyze) times the read alone: it runs the query without returning the rows, and shows the time it took and the number of HTTP requests. To time a load into a table, run the query in `CREATE TABLE ... AS`.

## Cloudflare R2

Cloudflare R2 has an [S3-compatible API](https://developers.cloudflare.com/r2/api/s3/api/). Create an [R2 API token](https://developers.cloudflare.com/r2/api/tokens/) in the Cloudflare dashboard. Put its access key ID and secret access key in an `r2` secret, with your Cloudflare account ID of 32 hexadecimal characters:

<SqlLogicTest id="data/object-storage/index/r2_secret" />

`ACCOUNT_ID` sets the endpoint to `⟨account ID⟩.r2.cloudflarestorage.com`. Read and write R2 files with `r2://` paths:

<SqlLogicTest id="data/object-storage/index_s3/r2_read" />

An `r2` secret needs `ACCOUNT_ID` or `ENDPOINT`. A secret without either is created, but queries on its paths fail with `R2 requires an endpoint`.

## MinIO

For MinIO, set `ENDPOINT` to the server's host and port, and `URL_STYLE` to `path`, since MinIO takes the bucket name in the path. When the server has no TLS, set `USE_SSL` to `false`:

<SqlLogicTest id="data/object-storage/index_s3/minio_secret" />

An `ENDPOINT` that starts with `http://` or `https://` decides TLS by itself, so `USE_SSL` can then be left out.

## Tigris

[Tigris](https://www.tigrisdata.com/) has an [S3-compatible API](https://www.tigrisdata.com/docs/api/s3/). It serves all its regions from one endpoint, `t3.storage.dev`, and routes each request to the Tigris region nearest the caller. Create an [access key](https://www.tigrisdata.com/docs/iam/manage-access-key/) in the Tigris dashboard. Requests are signed with the secret's `REGION`, but Tigris does not route by it, so set it to `auto`:

<SqlLogicTest id="data/object-storage/index/tigris_secret" />

The secret needs no `URL_STYLE`: Tigris takes the bucket name in the host name, which is the default.

Apps on [Fly.io](https://fly.io/) can also use `fly.storage.tigris.dev`, the endpoint that `fly storage create` sets up. It reaches the same buckets. When SereneDB runs on a Fly.io Machine, its requests to that endpoint stay on Fly's internal network and are served from the Machine's region when possible.

## Fastly Object Storage

[Fastly Object Storage](https://docs.fastly.com/products/object-storage) has an S3-compatible API with an endpoint per region, `⟨region⟩.object.fastlystorage.app`, such as `eu-central.object.fastlystorage.app`. [Create an access key](https://www.fastly.com/documentation/guides/platform/object-storage/working-with-object-storage/#creating-an-access-key) in the Fastly control panel. Set `REGION` to the region of the endpoint, and `URL_STYLE` to `path`, since Fastly takes the bucket name in the path:

<SqlLogicTest id="data/object-storage/index/fastly_secret" />

Fastly lists its regions in its guide to [Object Storage](https://www.fastly.com/documentation/guides/platform/object-storage/working-with-object-storage/#managing-object-storage-buckets-and-objects).

## Other S3-compatible services

Other services with an S3-compatible API work with an `s3` secret:

- `ENDPOINT` is the host name of the service.
- `REGION` is the region the service expects.
- `URL_STYLE 'path'` is for services that do not accept the bucket name in the host name.

To use a service's own URL scheme, such as `oss://`, a superuser adds the scheme to the `s3_url_scheme_aliases` setting. A secret for such a scheme needs `ENDPOINT` and `SCOPE`.

## Several buckets and secrets

A secret serves the paths that start with its `SCOPE`. The name of a bucket counts as a whole: `s3://logs` doesn't serve `s3://logs-2`. When several secrets match a path, the one with the longest `SCOPE` wins. `which_secret` shows the secret a path uses:

<SqlLogicTest id="data/object-storage/index/scope" />

[Secrets manager](./credentials.md) has the rules, and describes the secrets of the other services.

## Secret options

These options work in `s3` and `r2` secrets:

| Option | Description |
|---|---|
| `KEY_ID` | Access key ID. |
| `SECRET` | Secret access key. |
| `SESSION_TOKEN` | Session token of temporary credentials. |
| `REGION` | Region of the bucket. Without `ENDPOINT`, it also selects the Amazon S3 endpoint. Default: `us-east-1`. |
| `ENDPOINT` | Host name of the service, with an optional port. A leading `http://` or `https://` decides TLS. Default: the Amazon S3 endpoint of `REGION`. |
| `URL_STYLE` | `vhost` puts the bucket name in the host name, and `path` puts it in the path. `virtual` is the same as `vhost`. Default: `vhost`. |
| `USE_SSL` | `false` sends requests without TLS. Default: `true`. |
| `VERIFY_SSL` | `false` accepts any TLS certificate from the service. Default: `true`. |
| `SCOPE` | Path prefixes the secret serves, where a bucket's name [counts as a whole](#several-buckets-and-secrets). Default: all `s3://`, `s3a://` and `s3n://` paths for an `s3` secret, all `r2://` paths for an `r2` secret. |
| `REQUESTER_PAYS` | `true` reads from requester-pays buckets. Default: `false`. |
| `KMS_KEY_ID` | AWS KMS key that encrypts written files. |
| `SSE_C_KEY` | `s3` only. Base64-encoded 256-bit key that encrypts written files and decrypts read files. Needs HTTPS. |
| `ACCOUNT_ID` | `r2` only. Cloudflare account ID. Sets `ENDPOINT` to `⟨account ID⟩.r2.cloudflarestorage.com` and `URL_STYLE` to `path`. |
| `URL_COMPATIBILITY_MODE` | `true` reads `?` and pattern characters such as `*` in a path as part of the object name. Default: `false`. |
| `HTTP_PROXY` | Proxy server for the secret's requests. |
| `HTTP_PROXY_USERNAME` | User name for the proxy server. |
| `HTTP_PROXY_PASSWORD` | Password for the proxy server. |
| `EXTRA_HTTP_HEADERS` | A `MAP` of HTTP headers to add to each request. |

The `s3_*` settings, such as `s3_region` and `s3_endpoint`, fill in the options a secret leaves out. Only a superuser can change them. They are listed in [Files, object stores and caching](../../reference/settings.md#files-object-stores-and-caching).

A query fails with `Could not connect to server` when SereneDB cannot reach the endpoint of its secret. Check the secret's `ENDPOINT`, `REGION` and `USE_SSL`.

## Who can read and write

Reading an `s3://` path takes a superuser, a member of `pg_read_server_files` or a role with `USAGE` on a persistent secret for the path. Writing one takes a superuser, a member of `pg_write_server_files` or the same `USAGE`. Other roles get an error:

<SqlLogicTest id="data/object-storage/index/permission" />

A superuser's queries use every secret. Another role's use only the secrets it has `USAGE` on, also as a member of `pg_read_server_files`.

To let a role read and write a bucket, a superuser grants it `USAGE` on the bucket's secret, as in [Let a role use a secret](./credentials.md#grant-usage).

To share some of the files, a superuser creates a view over them and grants `SELECT` on it. The view reads the files with the rights of its owner and the persistent secrets of the server:

<SqlLogicTest id="data/object-storage/index_s3/view_grant" />

A role with `SELECT` on the view reads it without access to the files themselves:

<SqlLogicTest id="data/object-storage/index_s3/view_grant_read" />

See [Who uses secrets](./credentials.md#who-uses-secrets) for the rules.
