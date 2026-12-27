---
redirect_from:
    - /docs/sql/statements/create_subscription
title: "CREATE SUBSCRIPTION: replicate from Postgres"
sidebar_label: CREATE SUBSCRIPTION
description: "Replicate PostgreSQL tables into SereneDB with CREATE SUBSCRIPTION and logical replication: copy existing rows, then apply every committed change."
split: headings
sidebar_position: 19
---

import DocCallout from "@site/src/components/DocCallout";

A **subscription** makes SereneDB a logical replication subscriber of a PostgreSQL publisher. SereneDB connects to the publisher with the logical replication protocol (`pgoutput`), copies the existing rows of the published tables, and then applies every committed `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE` to local tables of the same name, the same way one PostgreSQL server subscribes to another.

```sql
-- On the PostgreSQL publisher (wal_level = logical):
CREATE TABLE orders (id integer PRIMARY KEY, customer text, total numeric(10, 2));
CREATE PUBLICATION shop_pub FOR TABLE orders;

-- On SereneDB:
CREATE SUBSCRIPTION shop_sub
  CONNECTION 'host=pg.internal port=5432 dbname=shop user=replicator password=secret'
  PUBLICATION shop_pub
  WITH (create_tables = true);
```

With `create_tables = true` the subscription [creates the published tables](#created-tables) and follows the publication as it changes. Without it, you create each table yourself before the subscription.

Subscriptions belong to the database they are created in, and rows are applied to tables of that database.

## `CREATE SUBSCRIPTION`

```sql
CREATE SUBSCRIPTION name
  CONNECTION 'conninfo'
  PUBLICATION publication_name [, ...]
  [ WITH ( option [= value] [, ...] ) ]
```

`CONNECTION` is a libpq connection string, in keyword/value or URI form (`postgresql://user:secret@pg.internal:5432/shop?sslmode=require`), parsed and applied the way libpq does:

- `host`, `hostaddr` and `port` may list several servers, tried in order, or in random order with `load_balance_hosts=random`. A `host` starting with `/` is the directory of the publisher's Unix-domain socket, and without `host` or `hostaddr` the connection goes to the socket in `/tmp`. TLS is not used over a Unix-domain socket.
- `target_session_attrs` (`any`, `read-write`, `read-only`, `primary`, `standby` or `prefer-standby`) skips servers in the wrong state, as libpq does.
- `user`, `password`, `dbname`, `application_name`, `options` and `connect_timeout`. Without a `user` from the string, the service file or `PGUSER`, it is the name of the subscription's owner, and `application_name` defaults to the subscription name. Without a `password`, it is looked up in `passfile`, and for a subscription a superuser owns also in `PGPASSFILE` or `~/.pgpass` of the server process, which must not be readable by group or others. Like PostgreSQL's subscriber, SereneDB appends `-c datestyle=ISO -c intervalstyle=postgres -c extra_float_digits=3` to `options` and asks for `UTF8`, so the publisher's own settings do not change how the values it sends are read.
- `service` takes defaults from the service file: `PGSERVICEFILE` or `~/.pg_service.conf`, then `pg_service.conf` in `PGSYSCONFDIR`. For a subscription a superuser owns, `PGSERVICE` names the service when the string does not, and options that neither the string nor the service file set come from the environment of the server process (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGSSLMODE` and the other libpq variables); a subscription another role owns takes nothing from the environment.
- `sslmode`, `sslrootcert`, `sslcert`, `sslkey`, `sslpassword` (the passphrase of an encrypted `sslkey`), `sslcrl`, `sslcrldir` and `sslsni`. For a subscription a superuser owns, certificates, keys and revocation lists default to the files in `~/.postgresql` of the server process, like libpq. These defaults follow the owner: a subscription reconnects under the new rules when its owner changes or gains or loses `SUPERUSER`.

GSSAPI and Kerberos authentication are not supported.

The publisher may require `trust`, `password`, `md5` or `scram-sha-256` authentication. `sslmode` works like in libpq: `disable` never uses TLS; `allow` connects without TLS and tries again with TLS when the publisher rejects the connection; `prefer` (the default) tries TLS first and falls back to an unencrypted connection when the publisher does not offer TLS, the TLS handshake fails or the publisher rejects the TLS connection; `require`, `verify-ca` and `verify-full` only connect with TLS. The publisher's certificate is checked whenever a root certificate is available, from `sslrootcert` or `~/.postgresql/root.crt` (`system` means the system trust store); `verify-ca` and `verify-full` fail without one, and `verify-full` also checks the host name. With `sslrootcert=system` the default `sslmode` is `verify-full`, and a weaker `sslmode` is refused.

`CREATE SUBSCRIPTION` connects to the publisher, reads the tables of its publications, and creates the replication slot before it returns, the same way PostgreSQL does. A publication that does not exist on the publisher is reported as a warning. Unless `create_tables` is `true`, every published table must already exist locally under the same schema and table name, otherwise the statement fails; columns are matched by name.

### Options

| Option | Default | Meaning |
|---|---|---|
| `connect` | `true` | `false` creates the subscription without contacting the publisher, so it has no tables until `ALTER SUBSCRIPTION ... REFRESH PUBLICATION`, which needs an enabled subscription: create the replication slot on the publisher and run `ALTER SUBSCRIPTION ... ENABLE` first. It also sets `enabled`, `create_slot` and `copy_data` to `false`, and asking for any of them to be `true` alongside it is an error. |
| `enabled` | `true` | Start replicating as soon as the subscription is committed. |
| `create_slot` | `true` | Create the replication slot on the publisher. With `false`, the slot must already exist. |
| `slot_name` | the subscription name | Name of the publisher's replication slot. `NONE` means no slot, and requires `enabled = false` and `create_slot = false`. |
| `copy_data` | `true` | Copy the rows that already exist in the published tables before streaming changes. Row filters and column lists of the publications are honored; a table that two publications send with different column lists makes `CREATE SUBSCRIPTION` and `REFRESH PUBLICATION` fail, as in PostgreSQL. The copy needs a PostgreSQL 15 or later publisher. |
| `create_tables` | `false` | Create the published tables, and follow the publications as they change; see [Tables the subscription creates](#created-tables). Needs a PostgreSQL 15 or later publisher and cannot be combined with `binary`. |
| `binary` | `false` | Ask the publisher to send values in binary format. Needs a PostgreSQL 14 or later publisher, and PostgreSQL 16 or later for the initial copy; an older one sends text. |
| `origin` | `any` | `none` asks the publisher to send only changes that did not themselves arrive through replication. Needs a PostgreSQL 16 or later publisher; an older one sends every change. |
| `disable_on_error` | `false` | Disable the subscription when applying a change fails, instead of reconnecting and retrying. |
| `password_required` | `true` | `false` lets a subscription connect without a password; only a superuser may set it. |
| `streaming` | `parallel` | `on` or `parallel` lets the publisher stream large transactions before they commit. SereneDB applies a streamed transaction as it arrives, in one local transaction that commits when the publisher's does, unless another streamed transaction with changes for the subscription is already in progress; when another transaction with such changes commits first or a subtransaction of it rolls back, it undoes that work and applies the transaction from a spool when it commits instead. Transactions on the publisher that change no subscribed table never delay it. `parallel` behaves like `on`. `off` makes the publisher hold a transaction until it commits. Needs a PostgreSQL 14 or later publisher. |
| `run_as_owner` | `false` | `false` applies the changes to each table as the table's owner, which the subscription owner must be able to `SET ROLE` to. `true` applies them as the subscription owner. |
| `failover` | `false` | Create the slot as a failover slot (PostgreSQL 17 or later publisher). |
| `synchronous_commit` | `off` | Stored for compatibility; every applied transaction is durable before its position is reported to the publisher. |
| `two_phase` | `false` | Only `false` is accepted. |

Creating a subscription requires the privileges of the [`pg_create_subscription`](../../../operate/security/privileges.md#predefined-roles) role and `CREATE` on the current database. A non-superuser must put a password in `CONNECTION` unless `password_required` is `false`. When `create_slot` is `true`, `CREATE SUBSCRIPTION` cannot run inside a transaction block, because a replication slot on the publisher cannot be rolled back.

## `ALTER SUBSCRIPTION`

```sql
ALTER SUBSCRIPTION name ENABLE
ALTER SUBSCRIPTION name DISABLE
ALTER SUBSCRIPTION name CONNECTION 'conninfo'
ALTER SUBSCRIPTION name SET PUBLICATION publication_name [, ...] [ WITH ( { refresh | copy_data } = bool [, ...] ) ]
ALTER SUBSCRIPTION name ADD PUBLICATION publication_name [, ...] [ WITH ( { refresh | copy_data } = bool [, ...] ) ]
ALTER SUBSCRIPTION name DROP PUBLICATION publication_name [, ...] [ WITH ( { refresh | copy_data } = bool [, ...] ) ]
ALTER SUBSCRIPTION name REFRESH PUBLICATION [ WITH ( copy_data = bool ) ]
ALTER SUBSCRIPTION name SET ( option = value [, ...] )
ALTER SUBSCRIPTION name SKIP ( lsn = 'X/Y' | NONE )
ALTER SUBSCRIPTION name RENAME TO new_name
ALTER SUBSCRIPTION name OWNER TO new_owner
```

Only the owner of a subscription may alter it, and only a superuser may alter one with `password_required = false`. Every change takes effect when the transaction commits: a running subscription reconnects with the new settings, a disabled one stays disconnected until `ENABLE`.

- `CONNECTION` replaces the connection string. Unless `password_required` is `false` or the subscription's owner is a superuser, the new string must contain a password, even when a superuser changes it.
- `SET (...)` accepts `slot_name`, `binary`, `streaming`, `origin`, `disable_on_error`, `password_required`, `run_as_owner`, `failover` and `synchronous_commit`. `slot_name = NONE` is only allowed on a disabled subscription. `failover` is only allowed on a disabled subscription with a slot, and changes the slot on the publisher, so it cannot run inside a transaction block.
- `SET`, `ADD` and `DROP PUBLICATION` change the publications the subscription asks for. With the default `refresh = true` the subscription must be enabled, the statement cannot run inside a transaction block, and the tables are refreshed as by `REFRESH PUBLICATION`, with its `copy_data` option; `refresh = false` only records the change. A subscription keeps at least one publication.
- `REFRESH PUBLICATION` reads the tables of the publications again. Tables that are new to the subscription are created when `create_tables` is `true`, copied (unless `copy_data = false`) and then replicated; tables no longer published stop being replicated. It needs an enabled subscription and cannot run inside a transaction block.
- `SKIP (lsn = 'X/Y')` makes the subscription skip the remote transaction that finishes at that LSN, for example one that fails to apply because of a constraint violation. The LSN must be past the subscription's current position, and only a superuser may set it. `NONE` clears it.
- `OWNER TO` requires being able to `SET ROLE` to the new owner and `CREATE` on the current database.

## `DROP SUBSCRIPTION`

```sql
DROP SUBSCRIPTION [ IF EXISTS ] name [ CASCADE | RESTRICT ]
```

Dropping a subscription stops its apply worker and drops its replication slot on the publisher before the statement returns. When the subscription has a slot, `DROP SUBSCRIPTION` cannot run inside a transaction block, and it fails if the publisher cannot be reached. Use `ALTER SUBSCRIPTION ... DISABLE` and then `ALTER SUBSCRIPTION ... SET (slot_name = NONE)` first to drop it without touching the publisher, for example when the publisher is gone.

A database that has subscriptions cannot be dropped, and a role that owns a subscription cannot be dropped.

## Applying changes

Each subscription has one apply worker. The apply workers and the table synchronization workers of all subscriptions share [`max_logical_replication_workers`](../../../reference/settings.md#logical-replication) slots; an apply worker that finds no free slot logs `out of logical replication worker slots` and starts once one frees. When it starts, it first copies the tables that are not synchronized yet. It opens one snapshot on the publisher and copies every such table from it, up to `max_sync_workers_per_subscription` tables at a time (fewer when not enough slots are free), each over its own publisher connection that shares the snapshot. Each table is copied in its own local transaction, which commits the rows together with the table's state `r` and the publisher position of the snapshot, so a table is either fully copied and marked ready or not at all; after a failure or a crash only the tables that did not finish are copied again. A single table is copied over the worker's own connection. Changes to the copied tables up to the snapshot's position are already in the copy, so the stream skips them. Then the worker streams changes. The copy needs a PostgreSQL 15 or later publisher; with an older one, the worker streams nothing while a table waits for its copy, so create and refresh the subscription with `copy_data = false`.

Remote transactions are applied atomically: other sessions see all of a remote transaction or none of it. While the worker is catching up, it applies consecutive remote transactions in one local transaction (up to 10000 of them or 100 ms) and commits when it runs out of received changes, so under load several remote transactions become visible together and a durable commit is paid once per group instead of once per remote transaction. Changes to a table within a group are applied together, unless one of the tables has triggers that fire on apply, which then see the changes in their original order.

Every applied remote transaction records the publisher position it reached, its LSN, in the same commit as its rows. The position is reported to the publisher only after that commit is durable, and after a restart or a crash the subscription resumes from the recorded position. A remote transaction is therefore applied exactly once: never lost, never applied twice. A transaction streamed while still in progress is applied as it arrives, in one local transaction that commits when the publisher's does, and is also kept in a spill buffer that goes to disk when it outgrows memory. When another transaction commits first or one of its subtransactions rolls back, the applied part is rolled back and the transaction is applied from the buffer when it commits; when it aborts, it is thrown away.

Conflicts follow PostgreSQL: an `UPDATE` or `DELETE` whose row does not exist locally is skipped and counted as `update_missing` or `delete_missing`; an `INSERT` or `UPDATE` that hits an existing unique key fails the apply as `insert_exists` or `update_exists`, or as `multiple_unique_conflicts` when the row hits several unique keys (primary key, unique constraints and unique indexes) at once. When applying fails, the worker reconnects after `wal_retrieve_retry_interval` (5 seconds by default) and resumes from the recorded position, unless `disable_on_error` is set, in which case the subscription is disabled. A write conflict with a concurrent local transaction is not an apply error: it is not counted in `apply_error_count` and does not disable the subscription, and the worker reconnects after 100 ms, doubling the wait up to 6.4 seconds while the conflicts repeat.

Any SereneDB table with the published table's name and columns can be the target, whatever its indexes; it needs no primary key or replica identity of its own. An `UPDATE` or `DELETE` finds its local rows by the columns the publisher sends as the row's identity: the primary key or replica identity index of the published table, or all of its columns with `REPLICA IDENTITY FULL`. PostgreSQL refuses such changes on a target that has neither a primary key nor a replica identity index unless the publisher sends `REPLICA IDENTITY FULL`; SereneDB applies them. A change sent by key reaches every local row with that key, and one sent with `REPLICA IDENTITY FULL` reaches one row equal to the old row.

A partitioned table on the publisher is replicated the way its publication sends it. With `publish_via_partition_root = true` its changes and its initial copy arrive under the name of the partitioned table, so create one local table with that name. Otherwise they arrive under the names of its partitions, so create a local table for each partition. With `create_tables = true` the subscription creates them.

Generated columns of the publisher are sent only by a publication with `publish_generated_columns = stored`. Their values land in plain local columns of the same name. A local generated column cannot take published values: the subscription fails with `logical replication target relation "..." has incompatible generated column`. A local generated column that the publication does not send is computed locally.

The worker applies changes with `session_replication_role` set to `replica`, like PostgreSQL's apply worker: only triggers enabled with `ALTER TABLE ... ENABLE REPLICA TRIGGER` or `ENABLE ALWAYS TRIGGER` fire, and foreign keys are not checked, so rows may arrive in any order. The same holds for the initial copy of a table. Otherwise the workers start with the settings stored for the owner of the subscription with [`ALTER ROLE ... SET`](./alter-role.md) and [`ALTER DATABASE ... SET`](../../../operate/configure.md#defaults-for-roles-and-databases). A `statement_timeout` or a `default_transaction_read_only` among them does not stop a worker, so a database can be read-only for its clients while the subscription writes into it.

A remote `TRUNCATE` is applied like PostgreSQL applies it: `CASCADE` also truncates the local tables that reference the truncated ones through foreign keys, and `RESTART IDENTITY` restarts the sequences their columns own.

The worker reports its position to the publisher every `wal_receiver_status_interval` (10 seconds by default). When the publisher sends nothing for `wal_receiver_timeout` (60 seconds by default), the worker first asks it for a reply halfway through and then drops the connection with `terminating logical replication worker due to timeout` and reconnects. The settings are described in [Logical replication settings](../../settings.md#logical-replication).

<DocCallout type="attention">

Without `create_tables = true`, local tables are not created for you. Create every published table locally before creating the subscription, with the same name and column names, and with types that can hold the published values.

</DocCallout>

## Tables the subscription creates {#created-tables}

With `create_tables = true`, a published table that does not exist locally is created, with its schema when that is missing too, then copied and replicated like any other. A local table that already exists must have the published columns, with the types listed below, and the same primary key; it can have more columns and indexes. The subscription takes it over and treats it like a table it created. To be copied into, it must be empty: a table that already has rows makes the statement fail, unless `copy_data = false` says to keep them.

- The table has the published columns and the primary key of the published table, unless a column list leaves out a part of the key. It has no other constraints and no defaults, because the publisher has already checked every row.
- Indexes of the publisher with the access method `inverted`, which its [extension `pg_serenedb`](../../../integrations/databases/pg-serenedb.md#search) adds, are created too, with a number added to the name when another table has a relation of that name. A dictionary named in such an index is looked up in the schema of the table and on the search path. When it is missing, `simple`, `trigrams` and the names of languages such as `english` create one in the schema of the table. When an index can't be created, the log says why, and the subscription goes on without it. Add any other index your queries need yourself.
- `vector(n)` and `halfvec(n)` of the extension pgvector become `FLOAT[n]`. An enum, a composite type and any other type without a counterpart in SereneDB become `TEXT`, with values as PostgreSQL prints them. A domain becomes the type it is based on. `char(n)` becomes `TEXT`, without the trailing spaces PostgreSQL pads its values with. `numeric` without a precision becomes `DECIMAL(38, 10)`, so give a column that needs more digits a precision on the publisher.
- The table belongs to the subscription's owner, who needs `CREATE` on its schema, or on the database when the schema is missing.
- `DROP SUBSCRIPTION` leaves the tables and their rows in place.

The subscription also follows what happens to the tables it created:

| On the publisher | On SereneDB |
|---|---|
| A table is added to a publication, or created where `FOR ALL TABLES` or `FOR TABLES IN SCHEMA` covers it | It is created and copied. |
| A table leaves the publications | Its rows stay as they are. When it is published again, it is copied again. |
| The options of a publication change, such as `publish` | The tables of the publication are copied again. |
| A partition is detached and attached again | It is copied again. |
| A table is dropped and created again, or renamed | It is copied again, under its new name when that has changed. |
| A column is added, or its type or the primary key changes | The table is altered in place, so its grants and indexes stay, and its rows are copied again. |
| An `inverted` index is created, changed, renamed or dropped | The same happens to the local index. Changes to all tables wait while it is built. |
| A value of an enum is renamed | The tables with a column of that type are copied again. |
| A column is dropped | The local column stays. Its values stay too, and new rows have `NULL` in it. |

While a table is copied again, queries on SereneDB see it as it was before. The copy then replaces all its rows, also those that only SereneDB still had, such as rows whose `DELETE` the publication did not publish.

PostgreSQL does not replicate these statements themselves. The subscription notices them with the first row that changes in the table afterwards; it notices changed options and attached partitions when it reads its publications again, which it also does whenever it starts. To have a statement noticed as soon as it commits, send this message in the same transaction:

```sql
-- On the publisher:
BEGIN;
ALTER PUBLICATION shop_pub ADD TABLE products;
SELECT pg_logical_emit_message(true, 'serenedb', '');
COMMIT;
```

`ALTER SUBSCRIPTION ... REFRESH PUBLICATION` has the same effect on SereneDB's side. With the [PostgreSQL extension](../../../integrations/databases/pg-serenedb.md), such statements send the message by themselves.

After two statements the subscription cannot tell that the rows of a table differ: `ALTER TABLE` with an expression that computes new values of the same type, such as `ALTER COLUMN name TYPE text USING lower(name)` on a `text` column, and `ALTER PUBLICATION` that takes the table off the `EXCEPT` list of a `FOR ALL TABLES` publication. After one of them, send the OID of the table to have it copied again:

```sql
-- On the publisher:
SELECT pg_logical_emit_message(true, 'serenedb', 'products'::regclass::oid::text);
```

Copying a table starts when the transactions open on the publisher at that moment have ended. Until the copy is done, changes to the other tables of the subscription wait. When a table cannot be created or altered, for example because a view uses the column whose type changes, the subscription logs the error and tries again after `wal_retrieve_retry_interval` until the cause is gone.

A value that the type of its column cannot hold, such as `NaN` in a `numeric` column or an infinite `interval`, stops the subscription the same way. Change the value on the publisher, then take the table off the publication and add it again:

```sql
-- On the publisher:
UPDATE products SET price = NULL WHERE price = 'NaN';

BEGIN;
ALTER PUBLICATION shop_pub DROP TABLE products;
ALTER PUBLICATION shop_pub ADD TABLE products;
COMMIT;
```

## Monitoring

| Relation | Shows |
|---|---|
| `pg_subscription` | Every subscription of the current database and its settings. `subskiplsn` is the pending `SKIP` position. As in PostgreSQL, every role can read every column except `subconninfo`, the connection string with its password, which only superusers can read; `SELECT *` therefore needs a superuser. |
| `pg_subscription_rel` | Every table of a subscription with its state: `i` while waiting for its initial copy, `r` once it is replicated, and in `srsublsn` the publisher position of its copy. |
| `pg_stat_subscription` | One row per subscription. While its apply worker is connected: `worker_type` (`apply`), `pid` (the subscription's oid, not a process id), `received_lsn` (the latest publisher position received), `latest_end_lsn` (the latest position durably applied), and the times of the last message sent by the publisher, received, and reported back; otherwise the worker columns are NULL. |
| `pg_stat_subscription_stats` | Per subscription, `apply_error_count`, `sync_error_count` and the `confl_*` conflict counters since the server started or since `stats_reset`. `pg_stat_reset_subscription_stats(subid)` resets them for one subscription, or for all of them when `subid` is `NULL`; only superusers may call it. |
| `pg_replication_origin`, `pg_replication_origin_status` | One origin `pg_<subscription oid>` per subscription, with the publisher position it has durably applied in `remote_lsn`. With the subscription disabled, `pg_replication_origin_advance()` moves that position, like in PostgreSQL; see [Replication Origin Functions](../functions/replication-origin.md). |

```sql
SELECT subname, received_lsn, latest_end_lsn, last_msg_receipt_time FROM pg_stat_subscription;
```

## Restoring from a backup

A server restored from a [backup](../../../operate/backup.md) starts with every subscription disabled and logs a warning for each one, because the publisher's replication slot has moved past the restored position and the original server may still be using it. Check that the slot can still provide what the restored server needs, or create a new slot and resynchronize, then run `ALTER SUBSCRIPTION ... ENABLE`. The subscription stays disabled across restarts until then.

## Limitations

- Prepared transactions (`two_phase`) are not replicated as such; they are applied when they commit.
- A change that violates a local constraint other than a unique key fails the apply, and the worker retries it until the conflict is fixed locally or the transaction is skipped with `SKIP`.
- Changes are applied to the local table with the published table's schema and name; there is no routing of rows into local partitions.
- `pg_subscription_rel` shows only the states `i` and `r`, because the pending tables are copied from one snapshot and the stream starts after all of them; `pg_stat_subscription` has no table synchronization or parallel apply rows.
- The counters in `pg_stat_subscription_stats` are kept in memory and start from zero when the server restarts; `confl_update_origin_differs` and `confl_delete_origin_differs` stay zero.
- `local_lsn` in `pg_replication_origin_status` is always `0/0`, and a subscription's origin can only be dropped with the subscription.
- Subscriptions belong to databases: after `USE` of a foreign server, `CREATE SUBSCRIPTION` fails with `CREATE SUBSCRIPTION needs a database, "<name>" is a server`, and `ALTER` and `DROP SUBSCRIPTION` find no subscription.
