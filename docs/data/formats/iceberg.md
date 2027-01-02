---
redirect_from:
    - /docs/configuration/iceberg_authentication
    - /docs/cookbook/network_cloud_storage/biglake_iceberg
    - /docs/cookbook/network_cloud_storage/s3_iceberg_import
    - /docs/guides/import/s3_iceberg_import
    - /docs/guides/network_cloud_storage/s3_iceberg_import
    - /docs/preview/guides/network_cloud_storage/s3_iceberg_import
    - /docs/stable/guides/network_cloud_storage/s3_iceberg_import
title: "Iceberg tables and REST catalogs in SQL"
sidebar_label: Iceberg
description: "Read one Iceberg table with iceberg_scan, or attach an Iceberg REST catalog such as BigLake, S3 Tables, Glue or Polaris and authenticate to it."
sidebar_position: 11
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB works with Apache Iceberg tables in two ways. `iceberg_scan` reads a single table from the path of its metadata file. An [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/) attached with [`CREATE SERVER`](../../reference/sql/statements/create-server.md) gives you all tables of the catalog as schemas and tables, for reading and writing.

On tables partitioned by a `REAL` or `DOUBLE` column, a single `DELETE` can remove matching rows from both the `NaN` partition and other partitions. Iceberg partition summaries record `NaN` in `contains_nan` and leave it out of the lower and upper bounds.

## Read one table with iceberg_scan

<a id="credentials"></a>

For a table in S3, first create an `S3` secret with your credentials and region. It can hold an access key and its secret, or a session token; [Object storage credentials](../object-storage/credentials.md) lists the options:

<SqlLogicTest id="data/formats/iceberg/s3_secret" />

<a id="loading-iceberg-tables-from-s3"></a>

To search an Iceberg table rather than load it, see [Search over Iceberg](../../search/recipes/indexing/iceberg.md).

Then pass the path of the table's metadata file to `iceberg_scan`:

<SqlLogicTest id="data/formats/iceberg/iceberg_scan_s3" />

Give the path of a `.metadata.json` file. A path to the table's folder fails when the folder has no `metadata/version-hint.text` file:

```console
ERROR:  Failed to read iceberg table. No version was provided and no version-hint could be found, globbing the filesystem to locate the latest version is disabled by default as this is considered unsafe and could result in reading uncommitted data. To enable this use 'SET unsafe_enable_version_guessing = true;'
```

To read a table that was copied or moved after it was written, pass `allow_moved_paths = true`. Its files are then found by their place in the table: `orders/metadata/v2.metadata.json` selects that snapshot and reads its files under `orders/`. The same holds for a metadata file directly in `orders/`, and for one in the directory the table's `write.metadata.path` names inside `orders/`. A file recorded outside the table's location is looked up by its last `data/` or `metadata/` directory; one with neither fails the scan with `Could not create full path from Iceberg Path (…) and the relative path (…)`.

If `iceberg_partition_stats` reports that a manifest `references 'partition_spec_id' 0 which doesn't exist`, the table metadata lacks the partition specification of that manifest. Check that the metadata and the manifest list belong to the same snapshot.

### Save a scan plan for a copied table

When you call `iceberg_scan_plan` with `allow_moved_paths = true`, the plan includes an extra `original_file_path` column. Keep it when passing tasks to `iceberg_scan_tasks`. The data and delete files open at their new locations, but position deletes still identify rows by the original data path. Without the column, a task fails if its delete file names the data file it belongs to. If the delete file names none, it is not applied: the rows it deletes are returned, without an error. A plan can include snapshots from before an upgrade to Iceberg v3, when row IDs were absent.

## Attach an Iceberg REST catalog

A REST catalog needs two sets of credentials:

1. **The catalog**: the REST API that serves table metadata and coordinates commits. You pick its authentication method on `CREATE SERVER`, directly or through an `ICEBERG` secret.
2. **The data files**: the Parquet and Avro files in object storage such as S3, GCS or R2. Either the catalog hands out storage credentials (*credential vending*), or you create a storage secret of your own.

The sections below list every supported method for both, what each is for, and which ones belong in production. Secrets are managed as described in [Object storage credentials](../object-storage/credentials.md); [`CREATE SECRET`](../../reference/sql/statements/create-secret.md) describes the statement. `CREATE SERVER` connects to the catalog right away, so an unreachable catalog or a wrong URI fails the statement.

### Which method should I use?

| Your catalog                                                        | Production                                                                   | Development and testing                                       |
| ------------------------------------------------------------------- | ---------------------------------------------------------------------------- | ------------------------------------------------------------ |
| Google BigLake (Lakehouse), SereneDB on your own hardware           | [Google service account key](#google-service-account-key)                    | [Your Google account](#google-user-account-adc), [static token](#static-bearer-token) |
| Google BigLake (Lakehouse), SereneDB on GCE or GKE                  | [Attached service account](#google-attached-service-account-metadata-server) | the same, or [your Google account](#google-user-account-adc)     |
| AWS S3 Tables, AWS Glue                                             | [SigV4](#aws-sigv4-s3-tables-and-glue)                                       | the same                                                      |
| Polaris, Lakekeeper, Nessie, Gravitino, or any catalog behind an OAuth2 identity provider | [OAuth2 client credentials](#oauth2-client-credentials)    | [static token](#static-bearer-token)                          |
| A local catalog without security (docker-compose, CI)               | none                                                                         | [no authentication](#no-authentication)                       |

For production, use machine identities that SereneDB can renew on its own: service accounts, OAuth2 clients and SigV4 keys. Credentials that come from a person's login, and tokens pasted by hand, are for development.

### Options of a catalog server {#catalog-options}

The `OPTIONS` of an `iceberg_fdw` server take the credentials described in the next sections, the options of every server, such as `secret`, `read_only` and [`max_staleness`](../../reference/sql/statements/create-server.md#options), and the ones in this table. [`ATTACH`](../../reference/sql/statements/attach.md) takes the same options in its list.

| Option | Meaning | Default |
| --- | --- | --- |
| `warehouse` | The warehouse of the catalog: its name, the ARN of a table bucket for S3 Tables, or an account or catalog for Glue | The catalog picks one |
| `uri` | The address of the REST API | Required, except with `endpoint_type` |
| `endpoint_type` | `s3_tables` or `glue` finds the address of the AWS service and signs the requests, see [AWS SigV4](#aws-sigv4-s3-tables-and-glue) | `rest` |
| `authorization_type` | How SereneDB identifies itself: `oauth2`, `google`, `sigv4` or `none`. It cannot be combined with `endpoint_type` | `oauth2` |
| `access_delegation_mode` | `vended_credentials` asks the catalog for storage credentials with each table; `none` reads and writes the data files with [your own secret](#bring-your-own-storage-secret) | `vended_credentials` |
| `default_schema` | The namespace that `USE` of the server makes current. A missing one fails the statement that creates the server | None |
| `support_nested_namespaces` | Lists namespaces inside of namespaces too, as schemas such as `"sales.eu"` | `false` |
| `table_resolution` | What a listing such as `sdb_columns()` shows of a table: with `lazy` its columns as of its last use, and none before the first; `eager` reads every table for each listing, one request per table | `lazy` |
| `default_region` | The region of the data files for credentials that name none | None |
| `sigv4_service`, `sigv4_region` | The service and the region in the signature of a request with `sigv4` | Those of the AWS endpoint, when `endpoint_type` names one |
| `extra_http_headers` | Headers that every request to the catalog carries, as the text of a map: `'{x-goog-user-project=my-project}'` | None |
| `stage_create_tables` | Creates a table together with its first rows, at the `COMMIT`. With `false`, `CREATE TABLE` creates it in the catalog at once, and a `ROLLBACK` leaves it there | `true`, and `false` with `endpoint_type` |
| `skip_create_table_metadata_updates` | Together with `stage_create_tables 'false'`: does not send the definition of a new table again with its first rows, for catalogs that refuse that | `false` |
| `disable_multi_table_commit` | Never commits several tables with one request. A transaction that changes a second table then fails | `false`, when the catalog offers such commits |
| `remove_files_on_delete` | Removes the files that a failed or rolled back statement wrote | `true`, and `false` with `endpoint_type` |
| `purge_requested` | `DROP TABLE` asks the catalog to delete the files of the table too | `false`, and `true` with `endpoint_type` |
| `default_table_location_from_namespace` | Puts a table that is created without a location below the `location` property of its namespace | `false` |
| `use_metadata_location` | Reads the metadata of a table from its file instead of the answer of the catalog | `false` |
| `encode_entire_prefix` | Sends the prefix that the catalog configures as one path segment, with its slashes encoded | `false` |

## Catalog authentication methods

### No authentication

For local catalogs that check no credentials, such as a Lakekeeper or Nessie in docker-compose on your laptop or a CI fixture:

<SqlLogicTest id="data/formats/iceberg/example_none" />

**Testing only.** With no credentials, there is nothing to renew and nothing to leak.

### Static bearer token

A catalog that accepts a bearer token can be attached with the token itself:

<SqlLogicTest id="data/formats/iceberg/example_static_token" />

**Testing only.** SereneDB can't renew a token you paste, so the connection stops working when the token expires. A Google token from `gcloud auth print-access-token` expires after **one hour**. All other methods give SereneDB a long-lived credential, from which it gets short-lived tokens for as long as the server runs. If a setup that worked stops after about an hour, a static token is the usual cause.

### OAuth2 client credentials

This is the machine-to-machine flow of [RFC 6749](https://datatracker.ietf.org/doc/html/rfc6749#section-4.4), used by catalogs behind an identity provider: [Apache Polaris](https://polaris.apache.org/), [Lakekeeper](https://docs.lakekeeper.io/) with Keycloak or Entra, and similar. Register a *client* with the identity provider and give SereneDB its ID and secret:

<SqlLogicTest id="data/formats/iceberg/example_client_credentials" />

**Suitable for production.** The client is a machine identity. SereneDB exchanges its credentials for access tokens and gets a new token before the old one expires, and once more when the catalog answers 401. `OAUTH2_SCOPE` defaults to `PRINCIPAL_ROLE:ALL`, the scope Polaris uses; set the scope of your identity provider if it differs.

### Google service account key

This is the standard credential for Google's [BigLake (Lakehouse) Iceberg catalog](#connect-to-google-biglake) when SereneDB runs outside Google Cloud. The key is a JSON file with an RSA private key. SereneDB signs short-lived tokens with it locally, through the [JWT bearer exchange](https://developers.google.com/identity/protocols/oauth2/service-account), and the key itself is never sent over the network. Copy the fields from the downloaded `key.json`:

<SqlLogicTest id="data/formats/iceberg/example_secret_sa" />

**Suitable for production.** [Google Cloud Storage](../object-storage/google-cloud-storage.md#service-account-key) shows how to create the account, grant it the three roles it needs and download the key. `PRIVATE_KEY_ID`, `TOKEN_URI` and `OAUTH2_SCOPE` (default `https://www.googleapis.com/auth/cloud-platform`) are optional. `sdb_secrets()` shows the `private_key` redacted, but a persistent secret stores it unencrypted.

### Google attached service account (metadata server)

When SereneDB runs **on Google Cloud**, on a GCE VM or in GKE, the machine has an identity of its own and a local metadata endpoint that hands out tokens for it. Create the secret without key fields:

<SqlLogicTest id="data/formats/iceberg/example_google_vm" />

**The best choice for production on Google Cloud.** No credential exists that could be stored, rotated or leaked, and it is the setup [Google recommends](https://cloud.google.com/docs/authentication) for workloads on its cloud. Without key fields the secret takes the application default credentials, so a key file named by `GOOGLE_APPLICATION_CREDENTIALS` or a `gcloud auth application-default login` on the server comes first. Details: [Google Cloud Storage](../object-storage/google-cloud-storage.md#attached-service-account).

### Google user account (ADC)

For development, SereneDB can act as *you*, with the refresh token that `gcloud auth application-default login` stores in `~/.config/gcloud/application_default_credentials.json`. Copy the fields from that file:

<SqlLogicTest id="data/formats/iceberg/example_google_adc" />

**Development only.** The credential is a person's identity. It stops working when the account changes and under [Workspace session-length policies](https://support.google.com/a/answer/9368756), often within days. Creating it again needs a login in a browser, and audit logs show the database's requests as that person's. Details and caveats: [Google Cloud Storage](../object-storage/google-cloud-storage.md#your-own-google-account-adc).

### AWS SigV4 (S3 Tables and Glue)

The Iceberg catalogs of AWS take no bearer tokens. Every request is signed with [Signature Version 4](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv.html), using AWS credentials from an `S3` secret. For [S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables.html), pass the ARN of the table bucket, and SereneDB takes the region and the endpoint from it:

<SqlLogicTest id="data/formats/iceberg/example_sigv4_s3tables" />

For the [Glue Data Catalog](https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html), the warehouse is one of these:

- your 12-digit account ID;
- `:` for the default catalog of the current account;
- `⟨account⟩:⟨catalog⟩` for a catalog of an account;
- `⟨catalog⟩/⟨child⟩` for a nested catalog of the current account;
- `⟨account⟩:⟨catalog⟩/⟨child⟩` for a nested catalog of an account.

Glue takes the region of its endpoint from the secret, so the `S3` secret must set `REGION`:

<SqlLogicTest id="data/formats/iceberg/example_sigv4_glue" />

**Suitable for production.** A signed request needs no token, so there is nothing to renew. [AWS credentials](../object-storage/credentials.md#aws-credentials) shows how to create the keys and limit them to the access they need.

<a id="data-file-access-the-second-plane"></a>

## Credentials for the data files

### Credential vending (default)

Without the `access_delegation_mode` option, SereneDB asks the catalog for **vended credentials**: short-lived storage credentials that the catalog issues for each table and that reach only that table:

<SqlLogicTest id="data/formats/iceberg/example_vended" />

**The preferred choice in production when the catalog supports it.** You manage one credential, and storage access covers exactly the tables you use. S3 Tables and Polaris vend credentials by default, and BigLake does when [credential vending](https://cloud.google.com/biglake/docs/credential-vending) is turned on for the catalog.

### Bring your own storage secret

When the catalog doesn't vend credentials, set `access_delegation_mode 'none'` and create a storage secret of the matching type: `s3`, [`gcs`](../object-storage/google-cloud-storage.md#hmac-keys), `r2` or `azure`. A BigLake catalog in its default `END_USER` mode, for example, answers a request for credentials with `FAILED_PRECONDITION`. [Step 2](#step-2-create-the-data-file-secret) and [step 3](#step-3-attach-the-catalog) of the BigLake setup show both statements.

SereneDB picks the secret for a data file by its scope, the longest matching prefix first, as described in [Secrets for different paths](../object-storage/credentials.md#creating-multiple-secrets-for-the-same-service-type). For data files in Google Cloud, permanent [HMAC keys](../object-storage/google-cloud-storage.md#hmac-keys) are the static option that is acceptable in production.

<a id="how-token-renewal-works"></a>

## Token renewal

All token-based methods get their first token during `CREATE SECRET`, so a wrong credential or an unreachable token endpoint fails that statement, before any query. SigV4, which signs each request, and the static token are the exceptions. After that, SereneDB gets a new token shortly before the old one expires. When the catalog unexpectedly answers 401, SereneDB gets a new token and sends the request again, once. There is nothing to configure.

<DocCallout type="attention">
    Persistent secrets are stored <strong>unencrypted</strong> in the server's files. Sensitive fields (<code>private_key</code>, <code>client_secret</code>, <code>refresh_token</code>, tokens) are redacted in <code>sdb_secrets()</code> output, but the files on disk are not. Protect the server's data directory and its backups as you would any credential store, and prefer methods that store little (SigV4 keys, client credentials) or nothing (an attached service account) over ones that store broad personal credentials.
</DocCallout>

## Geometry columns

The types `geometry` and `geography` of Iceberg read and write as [`GEOMETRY`](../../reference/sql/types/geometry.md) and [`GEOGRAPHY`](../../reference/sql/types/geography.md). They need a table with format version 3, which `CREATE TABLE` makes with `WITH ('format-version' = '3')`:

<SqlLogicTest id="data/formats/iceberg/geometry_table" hideResult />

- The type of a column names its coordinate reference system, and stands for `OGC:CRS84` when it names none. A `GEOMETRY` column without a coordinate reference system becomes `geometry(srid:0)`. A name that SereneDB doesn't know, such as `IGNF:LAMB93`, stays the name of the column's system: its shapes can be read and written, but not transformed.
- A coordinate reference system that you define yourself in PROJJSON goes into a property of the table, and the type of the column names the property, such as `geometry(projjson:crs-5f0c3a9be21d4478)`. Other engines find the definition there, as SereneDB does in their tables. Of a definition in WKT only the name is kept, and a warning says so.
- Iceberg has no types for shapes of one kind. A column of the type `GEOMETRY(Point, 3857)` keeps its coordinate reference system but not the limit to points, and a warning says so.
- A `geography` column can have any of Iceberg's edge algorithms. SereneDB writes `spherical`.
- A query with a condition on the shapes, such as `&&` or `ST_Intersects`, skips the data files whose bounding boxes can't match.
- A geometry column has no default value but `NULL`, and a table can't be partitioned by it.

In a table with format version 1 or 2, shapes are WKB in a `binary` column: `ST_GeomFromWKB` reads them, and a `GEOMETRY` value inserted into the column becomes WKB.

## Connect to Google BigLake

These steps connect SereneDB to a [BigLake Iceberg REST catalog](https://cloud.google.com/biglake/docs/blms-rest-catalog), Google's managed Iceberg catalog, also called the Lakehouse catalog, with full read **and write** access: `CREATE TABLE`, `INSERT` and atomic commits. The connection maintains itself after the setup, because SereneDB gets a new catalog token each hour for as long as the server runs.

### What you need

- A Google Cloud project with a BigLake Iceberg catalog and its Cloud Storage bucket. [Google's setup guide](https://cloud.google.com/biglake/docs/blms-rest-catalog) creates them.
- A Google credential for the **catalog**: a [service account key](#google-service-account-key) for production, the [attached service account](#google-attached-service-account-metadata-server) when SereneDB runs on Google Cloud, or [your own account](#google-user-account-adc) for development. [Google Cloud Storage](../object-storage/google-cloud-storage.md#which-credential-should-i-use) compares them.
- A credential for the **data files**: an [HMAC key](../object-storage/google-cloud-storage.md#hmac-keys) in the default setup ([step 2](#step-2-create-the-data-file-secret)).
- The roles `roles/biglake.editor` and `roles/serviceusage.serviceUsageConsumer` on the project, and `roles/storage.objectUser` on the bucket, for the identity you picked.

### Step 1: Create the catalog secret

Create an `ICEBERG` secret with `PROVIDER google` or the ADC fields, as in the three Google methods above. Set the `x-goog-user-project` header to your project ID in every variant: Google counts the requests against that project's quota.

### Step 2: Create the data-file secret

A BigLake catalog in the default `END_USER` credential mode hands out no storage credentials, so SereneDB reads the data files in the bucket with a credential you create. An [HMAC key](../object-storage/google-cloud-storage.md#hmac-keys) of the same service account needs no renewal:

<SqlLogicTest id="data/formats/iceberg/example_secret_hmac" />

If [credential vending](https://cloud.google.com/biglake/docs/credential-vending) is turned on for your catalog, skip this step. The catalog then gives SereneDB storage credentials for each table, and step 3 goes without the `access_delegation_mode` option.

### Step 3: Attach the catalog

<SqlLogicTest id="data/formats/iceberg/example_server" />

Two of the options need a word:

- **`warehouse`** has the form `bl://projects/⟨project⟩/catalogs/⟨catalog⟩`, which names a BigLake catalog. A catalog based on a bucket takes `gs://⟨bucket⟩`. Google rejects other forms with *"Unsupported warehouse name format"*.
- **`access_delegation_mode 'none'`** keeps SereneDB from asking the catalog for storage credentials, which a catalog in the default `END_USER` mode refuses, and makes it read the data files with the `gcs` secret from step 2. On a catalog with credential vending turned on, leave the option out: the default mode `vended_credentials` is the better choice.

### Step 4: Query and write

The namespaces of the catalog are schemas of the attached server:

<SqlLogicTest id="data/formats/iceberg/example_query" />

Writes go through the atomic commits of the catalog, so they are safe while other engines, such as Spark or BigQuery, use the same catalog:

<SqlLogicTest id="data/formats/iceberg/example_write" />

To search such a table with full-text and vector queries, keep an inverted index over it and refresh it with `REINDEX`: see [Search over Iceberg](../../search/recipes/indexing/iceberg.md).

### Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `Unsupported warehouse name format` | The warehouse doesn't have the form `bl://projects/⟨project⟩/catalogs/⟨catalog⟩` or `gs://⟨bucket⟩`. |
| `PERMISSION_DENIED` or HTTP 403 from the catalog | The identity lacks `roles/biglake.editor`, the `x-goog-user-project` header is missing, or the identity lacks `roles/serviceusage.serviceUsageConsumer`. |
| `FAILED_PRECONDITION` on table access | The catalog is in `END_USER` credential mode, and the server uses the default credential vending. Add `access_delegation_mode 'none'` and create a `gcs` secret for the data files ([step 2](#step-2-create-the-data-file-secret)). |
| HTTP 403 when reading data files | No `gcs` secret exists, or its identity lacks `roles/storage.objectUser` on the bucket. |
| `Could not parse 'private_key'` | The value is not the PEM private key of a service-account key file. Copy the `private_key` field of the key file whole. Its `\n` escapes work as they are, in plain `'...'` quotes or in `E'...'` quotes. |
| Everything worked, then stopped after about an hour | The server uses a raw access token (`TOKEN '...'`) instead of one of the credentials above. A raw token can't be renewed. |
| Creating a service account key is denied | Your organization blocks it by default; see [Service account key](../object-storage/google-cloud-storage.md#service-account-key). |
