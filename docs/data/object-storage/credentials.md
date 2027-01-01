---
redirect_from:
    - /docs/configuration/aws_credentials
    - /docs/configuration/secrets_manager
title: "Secrets manager: CREATE SECRET and S3 keys"
sidebar_label: Credentials and secrets
description: "Store credentials for object stores, databases and AI providers with CREATE SECRET, tie them to paths, and choose the right AWS credential."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The Secrets Manager stores the credentials that SereneDB needs to reach object stores, remote databases and web services. `CREATE SECRET` adds a secret:

<SqlLogicTest id="data/object-storage/credentials/create" />

A query on `'s3://⟨my-bucket⟩/orders.parquet'` then uses this key without naming it, because the path starts with the secret's `SCOPE`. Each path finds its own secret, so one query can join files from several accounts.

A secret works in all databases, but only for the session that created it. A [persistent secret](#persistent-secrets) belongs to the server and serves every session. Only a superuser can create, drop and list secrets. [Who uses secrets](#who-uses-secrets) explains how other roles get to the data behind them.

## Secret types {#types-of-secrets}

`TYPE` names the service that a secret is for:

| Type | Service | Details |
|---|---|---|
| `s3` | Amazon S3 and services with an S3-compatible API | [Object storage](./index.md), [AWS credentials](#aws-credentials) |
| `r2` | Cloudflare R2 | [Cloudflare R2](./index.md#cloudflare-r2) |
| `gcs` | Google Cloud Storage | [Google Cloud Storage](./google-cloud-storage.md) |
| `gcp` | Google Cloud: OAuth credentials for the Cloud Storage paths that no `gcs` secret with keys or a token matches | [Google Cloud Storage](./google-cloud-storage.md#cloud-storage-files-with-oauth) |
| `azure` | Azure Blob Storage | [Azure credentials](./azure.md) |
| `aws` | AWS: serves the `s3://`, `r2://` and `gcs://` paths that no secret of their own type matches, and Iceberg catalogs that take an `s3` secret. Its options are those of `s3`, except `SSE_C_KEY`. | [AWS credentials](#aws-credentials) |
| `iceberg` | Iceberg REST catalogs | [Iceberg catalog authentication](../formats/iceberg.md) |
| `http` | `http://` and `https://` URLs | [HTTP secrets](#http-secrets) |
| `huggingface` | `hf://` paths on Hugging Face | [HTTP secrets](#http-secrets) |
| `postgres` | PostgreSQL servers | [PostgreSQL secrets](#postgres-secrets) |
| `clickhouse` | ClickHouse servers | [ClickHouse secrets](#clickhouse-secrets) |
| `openai` | Model APIs compatible with OpenAI's, for the AI functions | [AI secrets](#ai-secrets) |
| `typesafe` | TypeSafe Jev or a local Kev server, for the AI function `ai_system_one` | [AI secrets](#ai-secrets) |

`sdb_secret_type_parameters()` lists the options of each type. This query shows those of an `http` secret:

<SqlLogicTest id="data/object-storage/credentials/options" />

`sdb_secret_types()` lists the types.

## Create a secret {#creating-a-secret}

[`CREATE SECRET`](../../reference/sql/statements/create-secret.md) fails when the name is taken. To change a secret, for example to rotate its key, replace it and give all of its options again:

<SqlLogicTest id="data/object-storage/credentials/replace" />

The next query uses the second key. Statements that are running take the new key of a persistent secret too, for the next file they open or when the old one is refused. `CREATE SECRET IF NOT EXISTS` leaves an existing secret as it is.

- A secret created without a name is called `__default_` and its type, such as `__default_s3`. There can be one per type.
- `CREATE SECRET` and `DROP SECRET` are part of their transaction, so `ROLLBACK` undoes them.
- Most secrets are stored without contacting the service. A wrong key shows up in the first query that uses it.
- The text of `CREATE SECRET` contains the credentials. psql keeps it in its history file, and superusers see it in `pg_stat_activity` until the session runs another statement. [Keeping keys out of scripts](#keeping-keys-out-of-scripts) shows how to read keys from environment variables.

### Secret providers {#secret-providers}

`PROVIDER` says where the values of a secret come from. The default is `config`, which takes them from the statement. These types have other providers as well:

| Type | Providers | Values |
|---|---|---|
| `s3`, `r2`, `aws` | `credential_chain`, `none` | `credential_chain` finds AWS credentials, see [Credential chain](#credential-chain); `none` sends the requests unsigned, see [Unsigned requests](#unsigned-requests) |
| `gcs` | `credential_chain`, `none` | `credential_chain` uses Google's application default credentials; `none` sends the requests unsigned |
| `gcp` | `credential_chain` (the default), `service_account`, `access_token` | See [Cloud Storage files with OAuth](./google-cloud-storage.md#cloud-storage-files-with-oauth) |
| `azure` | `service_principal`, `managed_identity`, `credential_chain`, `access_token` | See [Azure credentials](./azure.md#which-credential-should-i-use) |
| `iceberg` | `google` | See [Google service account key](../formats/iceberg.md#google-service-account-key) |
| `http` | `env` | The proxy from the server's environment variables `HTTP_PROXY`, `HTTP_PROXY_USERNAME` and `HTTP_PROXY_PASSWORD` |

[AWS credentials](#which-credential-should-i-use) shows the ways to authenticate to S3, including with the credentials of the machine that the server runs on.

<a id="scoping-secrets-to-paths"></a>

## Secrets for different paths {#creating-multiple-secrets-for-the-same-service-type}

`SCOPE` is the beginning of the paths that a secret serves. When several secrets of a type match a path, the longest scope wins. `which_secret` matches the secret type without regard to case and compares the path exactly as written. In this example, a second secret serves one folder of the bucket.

<SqlLogicTest id="data/object-storage/credentials/scopes" />

Different buckets can use different credentials in the same way, with one secret per bucket:

<SqlLogicTest id="data/object-storage/credentials/example_scope" />

- Scopes are compared as text, and upper and lower case differ.
- A scope that is only a bucket or a host, such as `s3://shop` or `https://example.com`, serves that one alone, not `s3://shop-archive/orders.parquet`. A longer scope is a prefix: `s3://shop/2024` also serves `s3://shop/2024-archive/orders.parquet`, so end the name of a folder with `/`.
- `SCOPE ['s3://orders/', 's3://invoices/']` gives a secret two scopes.
- Without `SCOPE`, a secret serves every path of its type. An `s3` secret then serves all `s3://`, `s3a://` and `s3n://` paths.
- When two scopes are equal, a temporary secret wins over a [persistent](#persistent-secrets) one. Within the same kind, the first name in alphabetical order wins.
- When no secret matches, the query reads the path without one, which works for public files. Requests to `s3://` paths can still carry [the server's own credentials](#the-servers-own-credentials).

SereneDB sends separate S3 bulk deletes for paths served by different S3 secrets, even if the secrets have the same keys, because each secret can refresh independently. Paths whose HTTP secrets set different proxies or headers are deleted separately too. When an Iceberg catalog renews S3 credentials, the retried request uses the refreshed secret's proxy settings and extra HTTP headers.

<a id="temporary-secrets"></a>

## Temporary and persistent secrets {#persistent-secrets}

A secret is temporary by default: only the session that created it sees and uses it, and it is gone when the session ends. `CREATE PERSISTENT SECRET` creates one for all sessions, which is also there after a restart:

<SqlLogicTest id="data/object-storage/credentials/persistent" />

<DocCallout type="attention">
    Persistent secrets are stored unencrypted in the server's files. Anyone who can read these files or a backup of them can read the credentials. That includes the members of <code>pg_read_server_files</code>, who can read server files with SQL.
</DocCallout>

What other sessions use, or what runs outside of a session, needs a persistent secret:

- Views, except temporary ones and those with `security_invoker`, and the indexes on them. A new version of the secret also serves the views that exist.
- [`SECURITY DEFINER`](../../reference/sql/statements/create-macro.md#sql-functions) functions.
- [Jobs](../../reference/sql/statements/create-job.md).
- Tables and indexes in an object store: see [Object store credentials](../../operate/storage.md#object-store-credentials).
- [Foreign servers](#postgres-secrets) made with `CREATE SERVER`. `ATTACH` belongs to the session and finds its secrets too.
- The default secret that `SET GLOBAL` names for the [AI functions](../../reference/sql/functions/ai.md#default-secret).
- Roles that are not superusers, which use a secret once they are [granted `USAGE` on it](#grant-usage).

`CREATE OR REPLACE PERSISTENT SECRET` replaces a persistent secret. Without the word `PERSISTENT`, the statement creates a temporary secret with the same name. Your session then uses this one, and all other sessions still use the persistent one.

## List secrets {#listing-secrets}

[`sdb_secrets()`](../../reference/system-catalogs/sdb-functions.md#sdb_secrets) lists the persistent secrets and the temporary ones of your session:

<SqlLogicTest id="data/object-storage/credentials/list" />

Its column `secret_string` shows the options of a secret. Passwords, keys and tokens appear as `redacted`:

<SqlLogicTest id="data/object-storage/credentials/redacted" />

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

<SqlLogicTest id="data/object-storage/credentials/other_role" />

## Drop a secret {#deleting-secrets}

[`DROP SECRET`](../../reference/sql/statements/create-secret.md#syntax-for-drop-secret) removes a secret. It fails when there is no secret with this name, unless you write `DROP SECRET IF EXISTS`:

<SqlLogicTest id="data/object-storage/credentials/drop" />

When a temporary and a persistent secret have the same name, `DROP SECRET` removes the temporary one. `DROP TEMPORARY SECRET` and `DROP PERSISTENT SECRET` say which of the two you mean:

<SqlLogicTest id="data/object-storage/credentials/drop_persistent" />

## Who uses secrets {#who-uses-secrets}

Files and URLs are read and written with every secret for a superuser, and for another role with the persistent secrets that it has [`USAGE`](#grant-usage) on. Its other requests go out without secrets, also when the role may [read or write server files](../../operate/security/privileges.md#server-files-and-urls). After `SET ROLE`, the role that it names counts:

| Statement | Secrets it uses |
|---|---|
| A query or a `COPY` | For a superuser, the persistent ones and those of the session. For another role, the persistent ones it has `USAGE` on |
| A query on a view | The persistent ones that the view's owner may use. With [`security_invoker`](../../reference/sql/statements/create-view.md#give-access-through-a-view), those of the role that runs the query |
| An SQL function | Those of the role that calls it. With [`SECURITY DEFINER`](../../reference/sql/statements/create-macro.md#sql-functions), the persistent ones that the function's owner may use |
| A query on a [foreign server](../../reference/sql/statements/create-server.md) | The persistent ones when the server's owner is a superuser, otherwise none |
| An AI function | For every role, the [default secret of the server](../../reference/sql/functions/ai.md#default-secret). Another secret only for a superuser |

When files of several roles meet in one statement, such as those of a view and of the role that queries it, the statement uses only the secrets that each of these roles may use.

To share private files without sharing the key, a superuser grants `USAGE` on the secret, or creates a view over the files and grants `SELECT` on it: see [Who can read and write](./index.md#who-can-read-and-write).

AWS keys from the server's environment are not secrets. They also sign the `s3://` requests of other roles that may read or write server files: see [The server's own credentials](#the-servers-own-credentials).

### Let a role use a secret {#grant-usage}

`GRANT USAGE ON SECRET` lets a role read and write the paths that begin with the `SCOPE` of a persistent secret, with this secret:

<SqlLogicTest id="data/object-storage/credentials/grant" />

The role needs no other right, and gets none: a path outside of the scope and a server file stay closed to it, and it can't read the key. `REVOKE` takes the access back:

<SqlLogicTest id="data/object-storage/credentials/revoke" />

- Give the secret a `SCOPE`. Without one, the grant on an `s3`, `r2`, `gcs`, `azure` or `huggingface` secret opens every path of its type, and the grant on another secret opens none.
- What the role may do with the files is up to the store. For a role that should only read, use a key that can only read.
- The longest scope wins among the secrets that the role has `USAGE` on.
- `CREATE OR REPLACE PERSISTENT SECRET` keeps the grants. A temporary secret can't be granted.
- The requests carry the credentials of the secret or none, never [those of the server](#the-servers-own-credentials).
- A redirect of an `http://` or `https://` URL is not followed.

## Keeping keys out of scripts

A key written into a `CREATE SECRET` statement ends up wherever the statement does: a script, a shell history, a notebook. Read it from the environment instead.

In `serenedb shell`, `getenv()` works inside the statement:

```sql
CREATE SECRET (
    TYPE s3,
    KEY_ID getenv('AWS_ACCESS_KEY_ID'),
    SECRET getenv('AWS_SECRET_ACCESS_KEY'),
    REGION 'us-east-1'
);
```

A server has no `getenv()`. From psql 15 or newer, read the variables on the client with `\getenv` and interpolate them:

```sql
\getenv key_id AWS_ACCESS_KEY_ID
\getenv secret AWS_SECRET_ACCESS_KEY
CREATE SECRET (TYPE s3, KEY_ID :'key_id', SECRET :'secret', REGION 'us-east-1');
```

## AWS credentials

SereneDB reads and writes AWS resources: files in S3, and Iceberg tables in the [S3 Tables and Glue catalogs](../formats/iceberg.md#aws-sigv4-s3-tables-and-glue). AWS signs every request with a static key pair ([Signature Version 4](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv.html)) and has no expiring bearer tokens for these services. The credential you configure is used as it is, for the catalog and for the data files, and there is nothing to renew. You configure it once, as an `s3` secret.

### Which credential should I use?

| Your situation | Use |
| --- | --- |
| Production | [Access keys](#access-keys) of a dedicated least-privilege IAM identity |
| A server running on AWS: EC2, EKS, ECS | [The server's own credentials](#the-servers-own-credentials) |
| An AWS profile, SSO, `credential_process` or a role to assume | [Credential chain](#credential-chain) |
| Temporary credentials from STS or an assumed role | [Session tokens](#session-tokens) |
| A public bucket, read without signing | [Unsigned requests](#unsigned-requests) |
| S3-compatible stores (MinIO, Cloudflare R2, Tigris, ...) | [Custom endpoints](#s3-compatible-stores), or the dedicated [`r2` secret type](./index.md#cloudflare-r2) |

### The server's own credentials

Wherever neither a secret nor the `s3_access_key_id` and `s3_secret_access_key` settings name keys, the server signs `s3://` requests with the credentials of its environment, found the way AWS tools find them:

1. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`.
2. The profile named by `AWS_PROFILE` (or `AWS_DEFAULT_PROFILE`, else `default`) in `~/.aws/credentials` and `~/.aws/config` (`AWS_SHARED_CREDENTIALS_FILE` and `AWS_CONFIG_FILE` name other files): its keys, its SSO session (after `aws sso login`; an expired SSO token is renewed with its refresh token), its `credential_process`, or the role in its `role_arn`, assumed with the credentials of its `source_profile`, `credential_source` or `web_identity_token_file`. Roles can chain through up to ten profiles; `external_id`, `role_session_name` and `duration_seconds` are honored.
3. A web identity: `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`, as EKS sets them for IAM roles for service accounts; the server exchanges the token for credentials with STS in the `AWS_REGION`.
4. The container credentials endpoint: `AWS_CONTAINER_CREDENTIALS_FULL_URI` or `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, with `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` or `AWS_CONTAINER_AUTHORIZATION_TOKEN`, as EKS Pod Identity and ECS set them.
5. The EC2 instance metadata service at `AWS_EC2_METADATA_SERVICE_ENDPOINT`, `http://169.254.169.254` by default, unless `AWS_EC2_METADATA_DISABLED` is `true`; it is asked for a session token first (IMDSv2), and without one only if `AWS_EC2_METADATA_V1_DISABLED` is not `true`. Until it gives credentials, requests go unsigned, and the server asks it again 10 seconds after it last failed to answer, then twice as long after each failure, up to five minutes.

STS, SSO and the SSO token service are reached at `AWS_ENDPOINT_URL_STS`, `AWS_ENDPOINT_URL_SSO` and `AWS_ENDPOINT_URL_SSO_OIDC`, at `AWS_ENDPOINT_URL`, or at the `endpoint_url` of the profile's `services` section when one is set, unless `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` is `true`.

Credentials that expire are fetched again five minutes before they do, so a server keeps working on them for as long as it runs, background work included. A fetch that fails is tried again 10 seconds after it ends; until then, requests use the credentials the server has while they last, and fail with the error of the fetch after that. Setting `s3_access_key_id` or `s3_secret_access_key`, even to an empty string, or turning `enable_global_s3_configuration` off, stops the server from using them. The keys are not settings, so `current_setting('s3_access_key_id')` does not show them.

Every role that may read or write server files reads and writes `s3://` paths with these credentials: superusers and the members of `pg_read_server_files` and `pg_write_server_files`. A role that opens a path only through a [grant on a secret](#grant-usage) doesn't. `SET GLOBAL enable_global_s3_configuration = off` stops this in every session until a [restart](../../reference/settings.md#change-a-setting).

The environment also gives the defaults of the region (`AWS_REGION` or `AWS_DEFAULT_REGION`) and, for S3-compatible stores, of the endpoint (`SDB_S3_ENDPOINT`), of TLS (`SDB_S3_USE_SSL`) and of the URL style (`SDB_S3_URL_STYLE`). A [server directory on an object store](../../operate/upgrades.md#server-directory) is read with these credentials, since the server needs them before it reads its secrets.

### Credential chain

A secret with `PROVIDER credential_chain` finds credentials the way the server finds its own, or along a `CHAIN` you name, and stores what it found:

<SqlLogicTest id="data/object-storage/credentials/example_chain" />

| Option | Meaning |
| --- | --- |
| `CHAIN` | Sources to try, in order, separated by `;`: `env`, `config` (the profile's keys or role), `sso`, `process` (the profile's `credential_process`), `web_identity`, `container`, `instance`, `sts` (assume `ASSUME_ROLE_ARN` with the server's own credentials). Without it, the order of [the server's own credentials](#the-servers-own-credentials) applies. |
| `PROFILE` | The profile to read; defaults to `AWS_PROFILE`, `AWS_DEFAULT_PROFILE` or `default`. |
| `ASSUME_ROLE_ARN`, `EXTERNAL_ID`, `SESSION_NAME` | A role to assume with the credentials the chain found first; needs a `CHAIN`. |
| `WEB_IDENTITY_TOKEN_FILE` | The token file of the `web_identity` source, in place of `AWS_WEB_IDENTITY_TOKEN_FILE`. |
| `REGION` | Defaults to `AWS_REGION`, `AWS_DEFAULT_REGION` or the profile's `region`. |
| `VALIDATION` | `'exists'` (default) fails `CREATE SECRET` when no source gives credentials; `'none'` creates the secret without looking for them, which its first use does. |
| `REFRESH` | `'auto'` (default) runs the chain again five minutes before the stored credentials expire, and when a request with them is refused; `'none'` keeps them. |

The options of `CONFIG` secrets that are not about keys (`ENDPOINT`, `URL_STYLE`, `USE_SSL`, `KMS_KEY_ID`, `SSE_C_KEY`, ...) work as well, and so does `ENDPOINT` from the profile's `services` section. With `REFRESH 'auto'` the secret keeps working past the lifetime of temporary credentials, background work included; `sdb_secrets()` shows when the stored ones expire as `expiration_epoch_ms`.

### Unsigned requests

A secret with `PROVIDER none` makes the requests whose paths it matches go out unsigned, even where the server has credentials of its own:

<SqlLogicTest id="data/object-storage/credentials/example_none" />

### Access keys

The standard AWS credential is an access key ID (`AKIA...`) and a secret access key, which belong to an IAM identity. For a database, create a **dedicated IAM user**: its keys keep working when people leave, and its access can be limited to what SereneDB needs:

```bash
# 1. Create the user
aws iam create-user --user-name serenedb-engine

# 2. Grant it access — attach a least-privilege policy (see below)
aws iam attach-user-policy --user-name serenedb-engine \
    --policy-arn arn:aws:iam::123456789012:policy/serenedb-engine-access

# 3. Create the key pair (the secret is shown exactly once — store it safely)
aws iam create-access-key --user-name serenedb-engine
```

For the policy, start from AWS's managed policies and narrow them down: [`AmazonS3TablesReadOnlyAccess` and `AmazonS3TablesFullAccess`](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-iam-awsmanpol-s3tables.html) for S3 Tables, [Glue's IAM actions](https://docs.aws.amazon.com/glue/latest/dg/security-iam.html) for the Glue catalog, and [`s3:GetObject`, `s3:PutObject` and `s3:ListBucket`](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html) on the buckets of the data files.

Keep `s3:ListBucket` next to `s3:GetObject`. Without it, S3 answers a request for a missing object with 403 where it would answer 404. SereneDB treats only a 404 as a missing file, so the 403 fails the statement with that error.

Put the keys in an `s3` secret. Attaching a Glue catalog needs the `REGION` in the secret, and S3 Tables take the region from the ARN of the table bucket:

<SqlLogicTest id="data/object-storage/credentials/example_config" />

This credential suits production, with the usual caveats of static keys: the key never expires on its own, so [rotate it](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_credentials_access-keys.html#Using_RotateAccessKey) on your schedule and delete the keys of deployments you shut down.

### Session tokens

When your organization issues only **temporary credentials**, from [STS](https://docs.aws.amazon.com/STS/latest/APIReference/welcome.html), an assumed role or SSO tooling, they come as three values that include a session token:

<SqlLogicTest id="data/object-storage/credentials/example_session" />

<DocCallout type="attention">
    Temporary credentials written into a secret expire, typically after 1 to 12 hours, and SereneDB can't renew them. When they lapse, create the secret again with fresh ones. They are fine for interactive sessions and testing. For unattended production use, prefer the permanent keys of a dedicated IAM user, a <a href="#credential-chain">credential chain</a> or <a href="#the-servers-own-credentials">the server's own credentials</a>, which the server renews.
</DocCallout>

### S3-compatible stores

An `s3` secret also works with any S3-compatible service. Point it at the service's endpoint:

<SqlLogicTest id="data/object-storage/credentials/example_compatible" />

Settings for particular services: [Cloudflare R2](./index.md#cloudflare-r2), [Tigris](./index.md#tigris), [Fastly](./index.md#fastly-object-storage).

### Credentials in URLs

An S3, GCS or R2 URL carries no credentials or other settings: in `s3://bucket/data.parquet?s3_access_key_id=...`, the `?` and the text after it are part of the object key, because the query text a URL is part of can end up in logs. When the store refuses a request for such a key, the error says how to turn URL parameters on.

A superuser turns URL parameters on for every session of the server with `SET s3_enable_deprecated_url_parameters = true`. A URL then sets `s3_region`, `s3_access_key_id`, `s3_secret_access_key`, `s3_session_token`, `s3_endpoint`, `s3_url_style`, `s3_use_ssl`, `s3_requester_pays`, `s3_sse_c_key` and `s3_version_id`, and for GCS also `gcs_user_project` and `gcs_generation`; any other parameter is an error. With `s3_url_compatibility_mode` on, the parameters stay part of the key.

`RESET s3_enable_deprecated_url_parameters` turns URL parameters off again. `SET s3_enable_deprecated_url_parameters = false` turns them off for good: the setting cannot be changed again while the server runs.

## HTTP and Hugging Face secrets {#http-secrets}

An `http` secret adds credentials to the requests for `http://` and `https://` URLs:

<SqlLogicTest id="data/object-storage/credentials/http" />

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

<SqlLogicTest id="data/object-storage/credentials/huggingface" />

## PostgreSQL secrets {#postgres-secrets}

A `postgres` secret holds [connection options](../../integrations/databases/postgresql.md#connection-string), so that other statements need no password:

<SqlLogicTest id="data/object-storage/credentials/postgres" />

`ATTACH` and a foreign server connect with it when they name it:

```sql
ATTACH '' AS shop (TYPE postgres, SECRET shop_login);

CREATE SERVER shop_server FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (secret 'shop_login');
```

- Options in the statement win over those of the secret. `ATTACH 'dbname=archive' AS archive (TYPE postgres, SECRET shop_login)` opens another database with the same login.
- A statement that names no secret takes the options it leaves out from the unnamed `postgres` secret, if there is one.
- The connection string can be a URI or `key=value` pairs, and so can the `URI` of the secret. What the statement leaves out comes from the secret in both forms.
- A foreign server belongs to all sessions, so its secret has to be persistent.

## ClickHouse secrets {#clickhouse-secrets}

A `clickhouse` secret holds the [connection options](../../integrations/databases/clickhouse.md#clickhouse-connection-options) of a ClickHouse server, or a `URI` that gives them all. Besides the options in this example, it takes `PORT` (the HTTP port of ClickHouse, `8123` by default and `8443` with `SECURE`), `DATABASE` and `SECURE`. `COMPRESSION` is `none`, `zstd` or `lz4`:

<SqlLogicTest id="data/object-storage/credentials/clickhouse" />

This secret has no name, so it fills in every option that a ClickHouse `ATTACH` leaves out. A persistent one does the same for a [`clickhouse_fdw` server](../../reference/sql/statements/create-server.md):

```sql
ATTACH 'database=events' AS analytics (TYPE clickhouse);
```

A connection string in URI form wins over the secret in the same way, part by part. To use a secret with a name, write `ATTACH '' AS analytics (TYPE clickhouse, SECRET ⟨name⟩)`. [ClickHouse](../../integrations/databases/clickhouse.md#clickhouse-secrets) shows a secret in use.

## AI provider secrets {#ai-secrets}

An `openai` or `typesafe` secret holds the API key, the address and the default model of an AI provider. [Providers](../../reference/sql/functions/ai.md#providers) lists the options and shows examples.

`CREATE SECRET` accepts any address in `BASE_URL`. The AI functions refuse one that doesn't start with `https://`, unless its host is local (`localhost`, `127.0.0.0/8` or `[::1]`) or a superuser turns on `sdb_ai_allow_insecure_endpoint`.

<a id="putting-a-credential-to-work"></a>

## See also

- [CREATE SECRET](../../reference/sql/statements/create-secret.md): the syntax of both statements.
- [Object storage](./index.md): reading and writing files in S3 and the services like it, with all of the secret's options.
- [Iceberg catalog authentication](../formats/iceberg.md#aws-sigv4-s3-tables-and-glue): attaching an S3 Tables or Glue Iceberg catalog with an AWS secret.
- [S3 Iceberg Import](../formats/iceberg.md): Iceberg tables in S3.
- [Privileges](../../operate/security/privileges.md): what roles without superuser rights may do.
