---
redirect_from:
    - /docs/configuration/google_cloud_credentials
    - /docs/cookbook/network_cloud_storage/gcs_import
    - /docs/guides/import/gcs_import
    - /docs/guides/network_cloud_storage/gcs_import
    - /docs/preview/guides/network_cloud_storage/gcs_import
    - /docs/stable/guides/network_cloud_storage/gcs_import
title: Google Cloud Storage
description: "Read and write gs:// files in Google Cloud Storage, and choose the Google credential for files and BigLake Iceberg catalogs."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB reads and writes files in Google Cloud Storage (GCS) over HTTP(S), and works with [Iceberg tables in a BigLake catalog](../formats/iceberg.md). You give it a credential once, as a secret in the [Secrets manager](./credentials.md).

## Credentials and configuration

To read and write files, create [HMAC keys](https://console.cloud.google.com/storage/settings;tab=interoperability) and put them in a `gcs` secret:

<SqlLogicTest id="data/object-storage/google-cloud-storage/example_001" />

A `gcs` secret without `SCOPE` serves all `gs://` and `gcs://` paths. [HMAC keys](#hmac-keys) shows how to create the keys with `gcloud`.

## Querying

With the secret in place, query a file by its `gs://` path:

<SqlLogicTest id="data/object-storage/google-cloud-storage/example_002" />

## Writing

`COPY ... TO` writes a table or a query result to a `gs://` path with the same secret:

<SqlLogicTest id="data/object-storage/google-cloud-storage_s3/write" />

## Which credential should I use?

Google signs each request with an OAuth access token that is valid for one hour. The credential you configure is a long-lived one, from which SereneDB gets fresh tokens on its own for as long as the server runs. There are four kinds:

| Your situation | Use |
| --- | --- |
| Production, with SereneDB on premises, on AWS or in any other data center | [Service account key](#service-account-key) |
| Production, with SereneDB on Google Cloud (GCE, GKE) | [Attached service account](#attached-service-account): there is no key to store |
| Personal use, development, trying things out from a laptop | [Your own Google account (ADC)](#your-own-google-account-adc) |
| Cloud Storage files without an Iceberg catalog | [A `gcp` secret](#cloud-storage-files-with-oauth), or [HMAC keys](#hmac-keys), which can also serve the data files next to a catalog credential |

## Service account key

A [service account](https://cloud.google.com/iam/docs/service-account-overview) is an identity for machines. It belongs to your project, so it keeps working when people leave, isn't subject to Workspace login policies, and can be set up by scripts. Its key is a JSON file that holds an RSA private key. SereneDB signs short-lived tokens with it (the [JWT-bearer exchange](https://developers.google.com/identity/protocols/oauth2/service-account)), and the key itself is never sent over the network. **Use this credential for a production deployment.**

### Creating one

```bash
# 1. Create the service account
gcloud iam service-accounts create serenedb-engine \
    --project=my-project

# 2. Grant it access to the Iceberg catalog and the bucket
gcloud projects add-iam-policy-binding my-project \
    --member=serviceAccount:serenedb-engine@my-project.iam.gserviceaccount.com \
    --role=roles/biglake.editor
gcloud projects add-iam-policy-binding my-project \
    --member=serviceAccount:serenedb-engine@my-project.iam.gserviceaccount.com \
    --role=roles/serviceusage.serviceUsageConsumer
gcloud storage buckets add-iam-policy-binding gs://my-bucket \
    --member=serviceAccount:serenedb-engine@my-project.iam.gserviceaccount.com \
    --role=roles/storage.objectUser

# 3. Download the key (one-time download — store it safely)
gcloud iam service-accounts keys create key.json \
    --iam-account=serenedb-engine@my-project.iam.gserviceaccount.com
```

<DocCallout type="attention">
    In organizations created after May 2024, Google <a href="https://cloud.google.com/resource-manager/docs/secure-by-default-organizations">turns off the creation of service account keys by default</a>. When step 3 fails with a policy error, an organization admin lifts <code>iam.disableServiceAccountKeyCreation</code> for the project:
    <code>gcloud org-policies reset iam.disableServiceAccountKeyCreation --project=my-project</code>
</DocCallout>

### Using it

Copy three fields of `key.json` into a secret. Paste the `private_key` value as it is in the file, with its `\n` sequences: SereneDB turns them into newlines. A key quoted as `E'...'`, which turns the `\n` sequences into newlines itself, works too:

<SqlLogicTest id="data/object-storage/google-cloud-storage/example_secret_sa" />

`PRIVATE_KEY_ID` is optional. It tells Google which key of the account signed the request, since an account can have up to 10 keys, for example while you rotate them. The secret also takes `TOKEN_URI`, which defaults to Google's token endpoint, and `OAUTH2_SCOPE`, which defaults to `https://www.googleapis.com/auth/cloud-platform`. `sdb_secrets()` shows `private_key` as `redacted`, but a [persistent secret](./credentials.md#persistent-secrets) stores it unencrypted.

## Attached service account

On Google Cloud (a GCE VM or GKE), the machine has an identity of its own, the [attached service account](https://cloud.google.com/docs/authentication#service-accounts), and a local metadata endpoint hands out its tokens. There is **no key at all** to download, store, rotate or leak. Google [recommends this setup](https://cloud.google.com/docs/authentication) for production workloads on its cloud.

Grant the VM's service account the three roles above, give the VM the `cloud-platform` access scope, and create the secret without key fields:

<SqlLogicTest id="data/object-storage/google-cloud-storage/example_secret_vm" />

With no key fields, SereneDB uses the application default credentials: the key or `authorized_user` file named by `GOOGLE_APPLICATION_CREDENTIALS`, else `application_default_credentials.json` in the gcloud configuration directory, else the metadata server. On a VM with neither file, that is the attached service account. `TOKEN_URI` belongs to a key and is refused without one.

## Your own Google account (ADC)

For development and personal use, SereneDB can act as *you*. Run:

```bash
gcloud auth application-default login
```

A browser opens, and once you approve, gcloud writes `~/.config/gcloud/application_default_credentials.json`. The file holds a **refresh token**, a long-lived credential of your Google account. Copy its three fields into a secret:

<SqlLogicTest id="data/object-storage/google-cloud-storage/example_secret_adc" />

The `client_id` and `client_secret` in the file identify the gcloud application and are the same for everyone. Only the `refresh_token` is yours.

<DocCallout type="attention">
    This credential is <strong>your personal identity</strong>, so keep it off shared and production servers. It stops working when your account is disabled, when your organization sets a <a href="https://support.google.com/a/answer/9368756">Google Cloud session-length policy</a> (tokens then expire every few hours), and when Google drops it under its limit of 100 refresh tokens per account and OAuth client. Cloud audit logs also show the queries under your name.
</DocCallout>

A `PROVIDER google` secret with no key fields reads the same file itself, on the machine SereneDB runs on: see [Attached service account](#attached-service-account).

## Cloud Storage files with OAuth

`gs://`, `gcs://` and `gcss://` paths (the last as the community `gcs` extension names them) can be read and written with OAuth tokens instead of HMAC keys, through a `gcp` secret. Its providers take the credential from where it already is:

<SqlLogicTest id="data/object-storage/google-cloud-storage/example_gcp" />

| Provider | Credential |
| --- | --- |
| `credential_chain` (default) | The application default credentials: the key or `authorized_user` file named by `GOOGLE_APPLICATION_CREDENTIALS`, else `application_default_credentials.json` in the gcloud configuration directory (`CLOUDSDK_CONFIG`, else `~/.config/gcloud`), else the metadata server of the machine (`GCE_METADATA_HOST` names another). |
| `service_account` | The service account key file at `SERVICE_ACCOUNT_KEY_PATH`, read when the secret is created. |
| `access_token` | The token in `ACCESS_TOKEN`, used as it is until it expires. |

Tokens are minted and renewed by the server; a request that Cloud Storage refuses is sent once more with a fresh token. A `gcs` secret with `PROVIDER credential_chain` uses the application default credentials as well, and a `gcs` secret with keys or a `BEARER_TOKEN` takes precedence over any `gcp` secret. A `gcp` secret without `SCOPE` matches every path.

## HMAC keys

[HMAC keys](https://cloud.google.com/storage/docs/authentication/hmackeys) are a permanent key pair for the S3-compatible endpoint of Cloud Storage, like AWS access keys. They never expire and need no tokens, because each request is signed with them. They work **only for Cloud Storage data files**: the BigLake catalog endpoint accepts OAuth tokens only, so HMAC keys can't attach an Iceberg catalog on their own. Next to any of the catalog credentials above, they can serve the data files.

```bash
gcloud storage hmac create serenedb-engine@my-project.iam.gserviceaccount.com \
    --project=my-project
```

The command prints an `accessId`, which starts with `GOOG1E...`, and a `secret` that is shown once. Put them in a `gcs` secret:

<SqlLogicTest id="data/object-storage/google-cloud-storage/example_secret_hmac" />

<DocCallout type="attention">
    An HMAC key is a permanent secret stored as plain text. Create it for a service account with narrow access. Some organizations turn HMAC keys off with the <code>storage.restrictAuthTypes</code> policy.
</DocCallout>

## Putting a credential to work

A credential only proves who SereneDB is. To connect to a BigLake Iceberg catalog, data files included, follow [Connect to Google BigLake](../formats/iceberg.md#connect-to-google-biglake). [Catalog authentication methods](../formats/iceberg.md#catalog-authentication-methods) lists the ways to authenticate to Iceberg catalogs in every cloud. To read and write files without a catalog, see [Querying](#querying) and [Writing](#writing) above.
