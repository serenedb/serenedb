---
title: "Secrets Manager: create, scope and list secrets"
sidebar_label: Secrets Manager
description: "Store credentials for S3, Azure and other services with CREATE SECRET. Make secrets temporary or persistent, scope them to paths and list them."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The **Secrets manager** provides a unified user interface for secrets across all backends that use them. Secrets can be scoped, so different storage prefixes can have different secrets, allowing for example to join data across organizations in a single query. Secrets can also be persisted, so that they do not need to be specified every time SereneDB is launched.

<DocCallout type="attention">
    Persistent secrets are stored in an unencrypted format.
</DocCallout>

## Types of Secrets

Secrets are typed, their type identifies which service they are for. The following secret types are available:

| Secret type   | Service / protocol             |
| ------------- | ------------------------------ |
| `aws`         | AWS: takes the options of `s3` and serves the `s3://`, `r2://` and `gcs://` paths that no secret of their own type matches; Iceberg catalogs accept it in place of `s3` |
| `azure`       | Azure Blob Storage             |
| `clickhouse`  | [ClickHouse](#clickhouse-secrets) |
| `gcp`         | Google Cloud: OAuth credentials for Cloud Storage paths that no `gcs` secret with keys or a token matches |
| `gcs`         | Google Cloud Storage           |
| `http`        | HTTP and HTTPS                 |
| `huggingface` | Hugging Face                   |
| `iceberg`     | Iceberg REST Catalog           |
| `openai`      | OpenAI-compatible model API, used by the [AI functions](../sql/functions/ai.md#providers) |
| `postgres`    | PostgreSQL                     |
| `r2`          | Cloudflare R2                  |
| `s3`          | AWS S3                         |
| `typesafe`    | TypeSafe Jev or a local Kev server, used by [`ai_system_one`](../sql/functions/ai.md#ai_system_one) |

`sdb_secret_types()` also lists `rds`, which cannot be created.

Per-cloud guides cover how to obtain each kind of credential and which one fits your deployment: [Google Cloud credentials](./google_cloud_credentials.md) (`gcs`, `gcp`, and `iceberg` targeting BigLake), [AWS credentials](./aws_credentials.md) (`s3`, and the S3 Tables / Glue catalogs), and [Azure credentials](./azure_credentials.md) (`azure`). For `iceberg` secrets in general — every supported catalog authentication method, and when to use which — see [Iceberg catalog authentication](./iceberg_authentication.md). The remaining types are single-credential and documented where they are used: [`r2`](../cookbook/network_cloud_storage/cloudflare_r2_import.md), [`http`](../cookbook/network_cloud_storage/http_import.md), `huggingface`, and `postgres`; [`clickhouse`](#clickhouse-secrets) is described below. An AI function refuses an [`openai` or `typesafe`](../sql/functions/ai.md#providers) secret whose `base_url` does not start with `https://`, unless its host is local (`localhost`, an address in `127.0.0.0/8` or `[::1]`) or `sdb_ai_allow_insecure_endpoint` is on; `CREATE SECRET` itself accepts such a secret.

For each type, there are one or more "secret providers" that specify how the secret is created. Secrets can also have an optional scope, which is a file path prefix that the secret applies to. When fetching a secret for a path, the secret scopes are compared to the path, returning the matching secret for the path. In the case of multiple matching secrets, the longest prefix is chosen.

## Creating a Secret

Secrets can be created using the [`CREATE SECRET` SQL statement](../sql/statements/create_secret/index.md). Secrets can be **temporary** or **persistent**. Temporary secrets are used by default and live in memory for the lifespan of the SereneDB instance. Persistent secrets are stored in an **unencrypted** format and are automatically loaded when SereneDB starts.

### Secret Providers

To create a secret, a **Secret Provider** needs to be used. A Secret Provider is a mechanism through which a secret is generated. To illustrate this, the `S3` secret type supports the `CONFIG` provider, which takes all configuration information in the `CREATE SECRET` statement. When no Secret Provider is specified, the `CONFIG` provider is used. The `credential_chain` provider of `s3`, `r2` and `aws` secrets finds AWS credentials automatically, as [AWS Credentials](aws_credentials.md#credential-chain) describes; the one of `gcs` and `gcp` secrets uses Google's application default credentials, and the one of `azure` secrets Azure's credential chain.

### Temporary Secrets

To create a temporary unscoped secret to access S3, we can now use the following:

<SqlLogicTest id="configuration/secrets_manager/example_001" />

Note that we implicitly use the default `CONFIG` secret provider here.

### Persistent Secrets

In order to persist secrets between SereneDB database instances, we can now use the `CREATE PERSISTENT SECRET` command, e.g.:

<SqlLogicTest id="configuration/secrets_manager/example_002" />

This writes the secret (unencrypted) so that it is available again the next time SereneDB starts.

## Deleting Secrets

Secrets can be deleted using the [`DROP SECRET` statement](../sql/statements/create_secret/index.md#syntax-for-drop-secret), e.g.:

<SqlLogicTest id="configuration/secrets_manager/example_004" />

## Creating Multiple Secrets for the Same Service Type

If two secrets exist for a service type, the scope can be used to decide which one should be used. For example:

<SqlLogicTest id="configuration/secrets_manager/example_005" />

<SqlLogicTest id="configuration/secrets_manager/example_006" />

Now, if the user queries something from `s3://⟨my-other-bucket⟩/something`, secret `secret2` will be chosen automatically for that request. To see which secret is being used, the `which_secret` table function can be used, which takes a path and a secret type as parameters:

<SqlLogicTest id="configuration/secrets_manager/example_007" />

## ClickHouse Secrets

A `clickhouse` secret holds the connection options of a ClickHouse server: `host`, `port` (its HTTP port, `8123` by default and `8443` with `secure`), `user`, `password`, `database`, `secure` and `compression` (`none`, `zstd` or `lz4`), or a `uri` that gives them all. `ATTACH '' AS name (TYPE clickhouse, SECRET secret_name)` connects with a named secret. Without `SECRET`, a ClickHouse `ATTACH`, and a [`clickhouse_fdw` server](../sql/statements/create_server/index.md), take every option their connection string leaves out from the unnamed `clickhouse` secret (`__default_clickhouse`), if there is one; a connection string in URI form ignores it.

```sql
CREATE SECRET (TYPE clickhouse, host 'clickhouse.internal', user 'reader', password 'secret', compression 'zstd');
ATTACH 'database=events' AS analytics (TYPE clickhouse);
```

## Who Uses Secrets

A function that reads files or URLs, such as `read_parquet`, uses secrets only for a superuser: for another role it reads without them, also when the role may read server files and URLs. A view reads with its owner's secrets when its owner is a superuser. A [foreign server](../sql/statements/create_server/index.md) owned by a role that is not a superuser connects without secrets.

## Listing Secrets

Secrets can be listed using the built-in table-producing function, e.g., by using the [`sdb_secrets()` table function](../sql/functions/metadata.md#sdb_secrets):

<SqlLogicTest id="configuration/secrets_manager/example_008" />

`sdb_secrets()` can be called only by a superuser. It shows the credentials of a secret as `redacted`: the `secret`, `session_token` and `http_proxy_password` of an `s3`, `r2`, `gcs` or `aws` secret, and its whole `refresh_info`, which repeats the options the secret was created with.
