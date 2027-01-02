---
redirect_from:
    - /docs/sql/statements/create_secret
title: CREATE SECRET
description: "Add a secret to the Secrets Manager with CREATE SECRET, remove it with DROP SECRET. psql keeps CREATE SECRET and its keys in its plain-text history."
split: headings
sidebar_position: 16
---

import DocCallout from "@site/src/components/DocCallout";

The `CREATE SECRET` statement creates a new secret in the [Secrets Manager](../../../data/object-storage/credentials.md). `CREATE SECRET` and `DROP SECRET` require a superuser.

## Syntax for `CREATE SECRET`

```sql
CREATE [ OR REPLACE ] [ PERSISTENT | TEMPORARY ] SECRET [ IF NOT EXISTS ] [ name ] (
    TYPE type
    [, PROVIDER provider ]
    [, SCOPE { 'path' | [ 'path' [, ...] ] } ]
    [, option value [, ...] ]
)
```

- `PERSISTENT` creates a secret for all sessions, which is also there after a restart, and which [`GRANT USAGE ON SECRET`](../../../data/object-storage/credentials.md#grant-usage) lets other roles use. Without it, or with `TEMPORARY`, the secret belongs to your session and ends with it: see [Temporary and persistent secrets](../../../data/object-storage/credentials.md#persistent-secrets).
- A secret without a `name` is called `__default_` and its type, such as `__default_s3`.
- `TYPE` names the service, and `PROVIDER` where the values come from: see [Secret types](../../../data/object-storage/credentials.md#types-of-secrets) and [Secret providers](../../../data/object-storage/credentials.md#secret-providers).
- `SCOPE` ties the secret to paths that begin with it, where the name of a bucket or a host counts as a whole: see [Secrets for different paths](../../../data/object-storage/credentials.md#creating-multiple-secrets-for-the-same-service-type).
- [`sdb_secret_type_parameters()`](../../system-catalogs/sdb-functions.md#sdb_secret_type_parameters) lists the options of each type. An option with the value `NULL` counts as not given.

<DocCallout type="attention">
psql keeps `CREATE SECRET` statements, with their credentials, in its history file as plain text. So does an interactive [`serenedb shell`](../../cli/serenedb-shell.md), in `~/.sdb_history` or the file that `SDB_HISTORY` names.
</DocCallout>

## Syntax for `DROP SECRET`

```sql
DROP [ PERSISTENT | TEMPORARY ] SECRET [ IF EXISTS ] name
```

Without `PERSISTENT` or `TEMPORARY`, the temporary secret of this name goes, and when there is none, the persistent one.
