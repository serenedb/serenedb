---
title: "Secrets Manager: store and scope credentials in SQL"
sidebar_label: Secrets Manager
description: "Store credentials for object stores, databases and AI providers with CREATE SECRET. Tie a secret to a path, keep it after a restart and see who uses it."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The Secrets Manager stores the credentials that SereneDB needs to reach object stores, remote databases and web services. `CREATE SECRET` adds a secret:

<SqlLogicTest id="configuration/secrets_manager/create" />

A query on `'s3://⟨my-bucket⟩/orders.parquet'` then uses this key without naming it, because the path starts with the secret's `SCOPE`. Each path finds its own secret, so one query can join files from several accounts.

Secrets belong to the server and work in all of its databases and sessions. Only a superuser can create, drop and list them. [Who uses secrets](#who-uses-secrets) explains how other roles get to the data behind them.

## Secret types {#types-of-secrets}

`TYPE` names the service that a secret is for:

| Type | Service | Details |
|---|---|---|
| `s3` | Amazon S3 and services with an S3-compatible API | [Object storage](../data/object-storage/index.md), [AWS credentials](aws_credentials.md) |
| `r2` | Cloudflare R2 | [Cloudflare R2](../data/object-storage/index.md#cloudflare-r2) |
| `gcs` | Google Cloud Storage | [Google Cloud credentials](google_cloud_credentials.md) |
| `gcp` | Google Cloud: OAuth credentials for the Cloud Storage paths that no `gcs` secret with keys or a token matches | [Google Cloud credentials](google_cloud_credentials.md#cloud-storage-files-with-oauth) |
| `azure` | Azure Blob Storage | [Azure credentials](azure_credentials.md) |
| `aws` | AWS: serves the `s3://`, `r2://` and `gcs://` paths that no secret of their own type matches, and Iceberg catalogs that take an `s3` secret. Its options are those of `s3`, except `SSE_C_KEY`. | [AWS credentials](aws_credentials.md) |
| `iceberg` | Iceberg REST catalogs | [Iceberg catalog authentication](iceberg_authentication.md) |
| `http` | `http://` and `https://` URLs | [HTTP secrets](#http-secrets) |
| `huggingface` | `hf://` paths on Hugging Face | [HTTP secrets](#http-secrets) |
| `postgres` | PostgreSQL servers | [PostgreSQL secrets](#postgres-secrets) |
| `clickhouse` | ClickHouse servers | [ClickHouse secrets](#clickhouse-secrets) |
| `openai` | Model APIs compatible with OpenAI's, for the AI functions | [AI secrets](#ai-secrets) |
| `typesafe` | TypeSafe Jev or a local Kev server, for the AI function `ai_system_one` | [AI secrets](#ai-secrets) |

`sdb_secret_type_parameters()` lists the options of each type. This query shows those of an `http` secret:

<SqlLogicTest id="configuration/secrets_manager/options" />

`sdb_secret_types()` lists the types. It also shows `rds`, a type that `CREATE SECRET` refuses.

## Create a secret {#creating-a-secret}

[`CREATE SECRET`](../sql/statements/create_secret/index.md) fails when the name is taken. To change a secret, for example to rotate its key, replace it and give all of its options again:

<SqlLogicTest id="configuration/secrets_manager/replace" />

The next query uses the second key, also when it reads through a view. `CREATE SECRET IF NOT EXISTS` leaves an existing secret as it is.

- A secret created without a name is called `__default_` and its type, such as `__default_s3`. There can be one per type.
- `CREATE SECRET` and `DROP SECRET` are part of their transaction, so `ROLLBACK` undoes them.
- Most secrets are stored without contacting the service. A wrong key shows up in the first query that uses it.
- The text of `CREATE SECRET` contains the credentials. psql keeps it in its history file, and superusers see it in `pg_stat_activity` until the session runs another statement. [Keeping keys out of scripts](aws_credentials.md#keeping-keys-out-of-scripts) shows how to read keys from environment variables.

### Secret providers {#secret-providers}

`PROVIDER` says where the values of a secret come from. The default is `config`, which takes them from the statement. These types have other providers as well:

| Type | Providers | Values |
|---|---|---|
| `s3`, `r2`, `aws` | `credential_chain`, `none` | `credential_chain` finds AWS credentials, see [Credential chain](aws_credentials.md#credential-chain); `none` sends the requests unsigned, see [Unsigned requests](aws_credentials.md#unsigned-requests) |
| `gcs` | `credential_chain`, `none` | `credential_chain` uses Google's application default credentials; `none` sends the requests unsigned |
| `gcp` | `credential_chain` (the default), `service_account`, `access_token` | See [Cloud Storage files with OAuth](google_cloud_credentials.md#cloud-storage-files-with-oauth) |
| `azure` | `service_principal`, `managed_identity`, `credential_chain`, `access_token` | See [Azure credentials](azure_credentials.md#which-credential-should-i-use) |
| `iceberg` | `google` | See [Google service account key](iceberg_authentication.md#google-service-account-key) |
| `http` | `env` | The proxy from the server's environment variables `HTTP_PROXY`, `HTTP_PROXY_USERNAME` and `HTTP_PROXY_PASSWORD` |

[AWS credentials](aws_credentials.md#which-credential-should-i-use) shows the ways to authenticate to S3, including with the credentials of the machine that the server runs on.

## Secrets for different paths {#creating-multiple-secrets-for-the-same-service-type}

`SCOPE` is the beginning of the paths that a secret serves. When several secrets of a type match a path, the longest scope wins. Here, a second secret serves one folder of the bucket. `which_secret` takes a path and a secret type, and returns the secret for that path:

<SqlLogicTest id="configuration/secrets_manager/scopes" />

- Scopes are compared as text, and upper and lower case differ. The scope `s3://shop` also matches `s3://shop-archive/orders.parquet`, so end a scope with `/`.
- `SCOPE ['s3://orders/', 's3://invoices/']` gives a secret two scopes.
- Without `SCOPE`, a secret serves every path of its type. An `s3` secret then serves all `s3://`, `s3a://` and `s3n://` paths.
- When two scopes are equal, a temporary secret wins over a [persistent](#persistent-secrets) one. Within the same kind, the first name in alphabetical order wins.
- When no secret matches, the query reads the path without one, which works for public files. Requests to `s3://` paths can still carry [the server's own credentials](aws_credentials.md#the-servers-own-credentials).

<a id="temporary-secrets"></a>

## Temporary and persistent secrets {#persistent-secrets}

A secret is temporary by default: the server keeps it in memory and forgets it when it stops. `CREATE PERSISTENT SECRET` creates one that is also there after a restart:

<SqlLogicTest id="configuration/secrets_manager/persistent" />

<DocCallout type="attention">
    Persistent secrets are stored unencrypted in the server's files. Anyone who can read these files or a backup of them can read the credentials. That includes the members of <code>pg_read_server_files</code>, who can read server files with SQL.
</DocCallout>

Tables and indexes in an object store need a persistent secret: see [Object store credentials](index_storage.md#object-store-credentials). So does a [foreign server](#postgres-secrets) that names a secret.

`CREATE OR REPLACE PERSISTENT SECRET` replaces a persistent secret. Without the word `PERSISTENT`, the statement creates a temporary secret with the same name beside it.

## List secrets {#listing-secrets}

[`sdb_secrets()`](../sql/functions/metadata.md#sdb_secrets) lists the secrets of the server:

<SqlLogicTest id="configuration/secrets_manager/list" />

Its column `secret_string` shows the options of a secret. Passwords, keys and tokens appear as `redacted`:

<SqlLogicTest id="configuration/secrets_manager/redacted" />

These options are hidden. `sdb_secrets()` shows all others as they are:

| Type | Hidden options |
|---|---|
| `s3`, `r2`, `gcs`, `aws` | `SECRET`, `SESSION_TOKEN`, `BEARER_TOKEN`, `SSE_C_KEY`, `HTTP_PROXY_PASSWORD`, and `REFRESH_INFO`, which repeats the options that the secret was created with |
| `azure` | `CONNECTION_STRING`, `CLIENT_SECRET`, `CLIENT_CERTIFICATE_PATH`, `ACCESS_TOKEN`, `PROXY_PASSWORD` |
| `iceberg` | `CLIENT_ID`, `CLIENT_SECRET`, `TOKEN`, `REFRESH_TOKEN`, `PRIVATE_KEY` |
| `http` | `BEARER_TOKEN`, `HTTP_PROXY_PASSWORD` |
| `huggingface` | `TOKEN` |
| `postgres` | `PASSWORD`, `SSLPASSWORD`, `OAUTH_CLIENT_SECRET`, `URI` |
| `clickhouse` | `PASSWORD`, `URI` |
| `openai`, `typesafe` | `API_KEY` |

A key in `EXTRA_HTTP_HEADERS` and a password in the address of `HTTP_PROXY` are therefore visible in the list. Use `BEARER_TOKEN` and `HTTP_PROXY_PASSWORD` for them where the service allows it.

Only a superuser can call `sdb_secrets()` and `which_secret`. Other roles get an error:

<SqlLogicTest id="configuration/secrets_manager/other_role" />

## Drop a secret {#deleting-secrets}

[`DROP SECRET`](../sql/statements/create_secret/index.md#syntax-for-drop-secret) removes a secret. It fails when there is no secret with this name, unless you write `DROP SECRET IF EXISTS`:

<SqlLogicTest id="configuration/secrets_manager/drop" />

When a temporary and a persistent secret have the same name, say which one to drop with `TEMPORARY` or `PERSISTENT`:

<SqlLogicTest id="configuration/secrets_manager/drop_persistent" />

## Who uses secrets {#who-uses-secrets}

Files and URLs are read and written with secrets only for a superuser. The requests of other roles go out without secrets, also when the role may [read or write server files](../security/privileges.md#server-files-and-urls). After `SET ROLE`, the role that it names counts:

| Statement | Secrets it uses |
|---|---|
| A query or a `COPY` | All for a superuser, none for another role |
| A query on a view | Those of the view's owner. With [`security_invoker`](../sql/statements/create_view/index.md#give-access-through-a-view), those of the role that runs the query |
| An SQL function | Those of the role that calls it. With [`SECURITY DEFINER`](../sql/statements/create_macro/index.md#sql-functions), those of the function's owner |
| A query on a [foreign server](../sql/statements/create_server/index.md) | Those of the server's owner |
| An AI function | For every role, the [default secret of the server](../sql/functions/ai.md#default-secret). Another secret only for a superuser |

To share private files without sharing the key, a superuser creates a view over them and grants `SELECT` on it: see [Who can read and write](../data/object-storage/index.md#who-can-read-and-write).

AWS keys from the server's environment are not secrets. They also sign the `s3://` requests of other roles that may read or write server files: see [The server's own credentials](aws_credentials.md#the-servers-own-credentials).

## HTTP and Hugging Face secrets {#http-secrets}

An `http` secret adds credentials to the requests for `http://` and `https://` URLs:

<SqlLogicTest id="configuration/secrets_manager/http" />

Always set `SCOPE` for an `http` secret. Without it, the token goes to every host that a query reads from.

| Option | Meaning |
|---|---|
| `BEARER_TOKEN` | Token for the `Authorization` header |
| `EXTRA_HTTP_HEADERS` | `MAP` of more headers, such as `MAP {'X-Api-Key': '⟨key⟩'}` |
| `HTTP_PROXY` | Proxy server, such as `proxy.example.com:3128` |
| `HTTP_PROXY_USERNAME` | User name for the proxy |
| `HTTP_PROXY_PASSWORD` | Password for the proxy |
| `VERIFY_SSL` | `false` accepts any TLS certificate. Default: `true` |

A `huggingface` secret holds the access token for `hf://` paths, such as `'hf://datasets/⟨owner⟩/⟨dataset⟩/orders.parquet'`:

<SqlLogicTest id="configuration/secrets_manager/huggingface" />

## PostgreSQL secrets {#postgres-secrets}

A `postgres` secret holds [connection options](../integrations/databases/postgresql.md#connection-string), so that other statements need no password:

<SqlLogicTest id="configuration/secrets_manager/postgres" />

`ATTACH` and a foreign server connect with it when they name it:

```sql
ATTACH '' AS shop (TYPE postgres, SECRET shop_login);

CREATE SERVER shop_server FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (secret 'shop_login');
```

- Options in the statement win over those of the secret. `ATTACH 'dbname=archive' AS archive (TYPE postgres, SECRET shop_login)` opens another database with the same login.
- A statement that names no secret takes the options it leaves out from the unnamed `postgres` secret, if there is one.
- Write these options as `key=value` pairs, because a connection string in URI form doesn't combine with a secret. The secret itself can hold a `URI`, and the connection string is then empty.
- A foreign server connects each time SereneDB starts, so its secret has to be persistent.

## ClickHouse secrets {#clickhouse-secrets}

A `clickhouse` secret holds the [connection options](../integrations/databases/clickhouse.md#clickhouse-connection-options) of a ClickHouse server, or a `URI` that gives them all. Besides the options in this example, it takes `PORT` (the HTTP port of ClickHouse, `8123` by default and `8443` with `SECURE`), `DATABASE` and `SECURE`. `COMPRESSION` is `none`, `zstd` or `lz4`:

<SqlLogicTest id="configuration/secrets_manager/clickhouse" />

This secret has no name, so it fills in every option that a ClickHouse `ATTACH` or a [`clickhouse_fdw` server](../sql/statements/create_server/index.md) leaves out:

```sql
ATTACH 'database=events' AS analytics (TYPE clickhouse);
```

A connection string in URI form takes nothing from the secret. To use a secret with a name, write `ATTACH '' AS analytics (TYPE clickhouse, SECRET ⟨name⟩)`. A `clickhouse_fdw` server can't name a secret. [ClickHouse](../integrations/databases/clickhouse.md#clickhouse-secrets) shows a secret in use.

## AI provider secrets {#ai-secrets}

An `openai` or `typesafe` secret holds the API key, the address and the default model of an AI provider. [Providers](../sql/functions/ai.md#providers) lists the options and shows examples.

`CREATE SECRET` accepts any address in `BASE_URL`. The AI functions refuse one that doesn't start with `https://`, unless its host is local (`localhost`, `127.0.0.0/8` or `[::1]`) or a superuser turns on `sdb_ai_allow_insecure_endpoint`.

## See also

- [CREATE SECRET](../sql/statements/create_secret/index.md): the syntax of both statements.
- [Object storage](../data/object-storage/index.md): secrets for S3 and the services like it, with all of their options.
- [Privileges](../security/privileges.md): what roles without superuser rights may do.
