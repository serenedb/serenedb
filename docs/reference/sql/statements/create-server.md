---
redirect_from:
    - /docs/sql/statements/create_server
title: CREATE SERVER
description: "Connect to PostgreSQL or ClickHouse through a foreign server with CREATE SERVER. It survives restarts, and USAGE privileges control who can query it."
split: headings
sidebar_position: 18
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-server.diagram.js';

import DocCallout from "@site/src/components/DocCallout";

A **foreign server** names a database outside this server, together with what is needed to reach it, and stores that definition in the catalog. The database is in ClickHouse or PostgreSQL, in an Iceberg REST catalog, or in the directory of another SereneDB server. Once created, the server is a catalog you query like any other: `server_name.schema.table`.

[`ATTACH`](./attach.md) opens the same databases, but only for the session that runs it, and only a superuser can run it. A foreign server is **catalog DDL**: every session sees it in every database, and so do [jobs](./create-job.md) and stored views. It survives a restart, has an owner, and is protected by `USAGE` privileges.

| | [`ATTACH`](./attach.md) | `CREATE SERVER` |
|---|---|---|
| Who sees it | The session that attached it | Every session, in every database |
| How long it lasts | Until `DETACH` or the end of the session | Until `DROP SERVER`, also across restarts |
| Credentials | In the connection string or in a secret | In the server's `OPTIONS` or in a persistent secret |
| Access control | Superusers only | `USAGE` on the server, which its owner grants |
| Catalog visibility | `SHOW DATABASES` and `pg_foreign_server`, in its session | `SHOW DATABASES` and `pg_foreign_server` |

## `CREATE SERVER`

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

Create a server over ClickHouse:

```sql
CREATE SERVER analytics FOREIGN DATA WRAPPER clickhouse_fdw
  OPTIONS (host 'clickhouse.internal', port '8123', database 'events');
```

…and over PostgreSQL:

```sql
CREATE SERVER orders FOREIGN DATA WRAPPER postgres_fdw
  OPTIONS (host 'pg.internal', port '5432', database 'shop', user 'reader', password 'secret');
```

### Foreign-data wrappers

The wrapper name selects the connector. Five are implemented:

| `FOREIGN DATA WRAPPER` | Connects to |
|---|---|
| `adbc_fdw` | Any database that has an [ADBC driver](../../../integrations/databases/adbc.md) installed on the server |
| `clickhouse_fdw` | [ClickHouse](../../../integrations/databases/clickhouse.md), over its HTTP interface |
| `iceberg_fdw` | An Iceberg REST catalog; its options and authentication are on [Iceberg Catalog Authentication](../../../data/formats/iceberg.md) |
| `postgres_fdw` | [PostgreSQL](../../../integrations/databases/postgresql.md), over the wire protocol |
| `serenedb_fdw` | A database in the server directory of another SereneDB server, read-only; see [Read-only SereneDB databases](#read-only-serenedb-databases) |

Any other wrapper name is rejected at `CREATE SERVER` time.

### Server names

A server name is a **bare identifier** — servers are not schema-qualified, so `CREATE SERVER a.b` is a syntax error rather than a server named `a.b`. Reserved keywords must be quoted (`CREATE SERVER "select" …`).

Servers and databases share one set of names: two servers cannot have the same name, and a server cannot take the name of a database. A session can [attach](./attach.md) something under the name of a server, which hides the server from that session only.

### `OPTIONS`

`OPTIONS` is a list of `key 'value'` pairs. Keys are identifiers: unquoted ones are taken in lower case, and a quoted one has to match exactly, so `"PASSWORD"` fails with `invalid option "PASSWORD"`. Values are always **single-quoted strings**, including numeric ones like `port '8123'`, and may contain spaces (`password 'pass word'`). A key that is given twice, also once by its alias, fails with `option "..." provided more than once`.

Common keys of ClickHouse and PostgreSQL servers:

| Option | Aliases | Meaning |
|---|---|---|
| `host` | `hostname` | Remote host |
| `port` | | Remote port |
| `user` | `username` | Remote role |
| `password` | `passwd` (ClickHouse) | Password for that role |
| `database` | `dbname` | Remote database |
| `secure` (ClickHouse) | `ssl` (ClickHouse) | Use TLS; PostgreSQL has `sslmode` for it |
| `uri` | | A connection string with these values; an option given beside it wins |

`clickhouse_fdw`, `iceberg_fdw` and `postgres_fdw` servers also take these:

| Option | Meaning | Default |
|---|---|---|
| `secret` | The name of a [persistent secret](../../../data/object-storage/credentials.md#persistent-secrets) that gives the options the server leaves out | The unnamed persistent secret of the server's type, when there is one |
| `read_only` | `'true'` makes every statement that changes the remote database fail with `server "..." is read-only` | `'false'` |
| `max_staleness` | How old the columns of a table may be before SereneDB reads them again, such as `'10 minutes'`; see [Changes on the remote](#changes-on-the-remote) | No limit, and `'0 seconds'` for `iceberg_fdw` |

A `postgres_fdw` server passes connection parameters beyond this list, such as `sslpassword` or `connect_timeout`, on to its PostgreSQL connection. A `clickhouse_fdw` server connects to the HTTP port of ClickHouse, `8123` by default and `8443` with `secure`, where the server certificate is checked as `enable_server_cert_verification` and `ca_cert_file` say. It also takes `compression` (`lz4`, the default, `zstd` or `none`), which compresses the rows sent in both directions. The pages on [ClickHouse](../../../integrations/databases/clickhouse.md#clickhouse-connection-options), [PostgreSQL](../../../integrations/databases/postgresql.md#postgresql-attach-options) and [Iceberg](../../../data/formats/iceberg.md) have the other options of each connector. An option that the connector does not recognize fails the statement, such as `invalid option "sslpassword"` from `clickhouse_fdw`, and the hint names the nearest one it knows.

A secret of type [`postgres`](../../../data/object-storage/credentials.md#postgres-secrets), [`clickhouse`](../../../data/object-storage/credentials.md#clickhouse-secrets) or `iceberg` keeps the credentials out of the server's options. The options of the server win over those of the secret.

### The connection is checked at once {#connectivity-is-validated-eagerly}

`CREATE SERVER` connects to the remote **before** persisting anything. If the connection fails — wrong host, unknown role, bad password — the statement fails with `could not connect to server "..."` and the remote's own message, and leaves nothing behind:

```sql
-- Rejected: no such role on the remote. Nothing is persisted.
CREATE SERVER orders FOREIGN DATA WRAPPER postgres_fdw
  OPTIONS (host 'pg.internal', port '5432', database 'shop', user 'nosuchrole');
```

This makes a successful `CREATE SERVER` a positive statement about reachability, not just a recorded intention.

### `IF NOT EXISTS`

`IF NOT EXISTS` makes the statement a no-op, with a notice, when a server or a database of that name exists. The check happens **before** the connection attempt, so the `OPTIONS` of a skipped `CREATE SERVER` are never applied — an existing server is not reconfigured by re-running `CREATE SERVER IF NOT EXISTS` with different options. Without `IF NOT EXISTS`, the statement fails with `server "..." already exists` or `database "..." already exists`.

<DocCallout type="attention">

There is no `CREATE OR REPLACE SERVER`. [`ALTER SERVER`](#alter-server) changes the options of a server and keeps what depends on it.

</DocCallout>

## `ALTER SERVER`

```sql
ALTER SERVER name OPTIONS ( [ ADD | SET | DROP ] option [ 'value' ] [, ...] )
ALTER SERVER name RENAME TO new_name
ALTER SERVER name OWNER TO new_owner
```

`OPTIONS` changes the options it names and keeps the others. `ADD`, the default, gives an option the server does not have, `SET` changes one it has, and `DROP` removes one. `ADD` of an option that is there fails with `option "..." provided more than once`, and `SET` or `DROP` of a missing one with `option "..." not found`:

```sql
ALTER SERVER orders OPTIONS (SET password 'other secret', ADD connect_timeout '5');
```

The statement connects with the changed options, and when that fails, the server stays as it was. Views and indexes that read through the server stay, also after `RENAME TO`, and use the changed server from then on. The foreign-data wrapper of a server cannot be changed.

`ALTER SERVER ... OPTIONS` and `RENAME TO` also work on what the session attached with [`ATTACH`](./attach.md).

`OWNER TO` hands the server to another role. [Privileges](#privileges) says who may do that, and what a server of a role without `SUPERUSER` may set:

```sql
ALTER SERVER analytics OWNER TO etl;
```

## Querying through a server

The name of a server stands where the name of a database does, in front of the schema:

```sql
SELECT id, val FROM analytics.events.pageviews ORDER BY id;
```

Where the connector supports writes, DDL and DML work through the server too — the PostgreSQL connector, for example, accepts schema and table creation:

```sql
CREATE SCHEMA orders.staging;
CREATE TABLE orders.staging.import (id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO orders.staging.import VALUES (1, 'first');
```

Filter pushdown applies as it does for an attachment: equality, `IN` and other supported predicates are translated into the remote query rather than filtered locally. A predicate the connector cannot translate, such as one comparing a PostgreSQL enum column with a constant, is filtered locally.

To see the queries sent to the remote, enable the `PostgresQueryLog` or `ClickHouseQueryLog` [log type](../../../operate/logging.md#list-of-available-log-types) with the `memory` [log storage](../../../operate/logging.md#log-storages), and read them, with their durations, from `sdb_logs_parsed`. The server logs to `stdout` by default, which `sdb_logs_parsed` cannot read. Both choices apply to the whole server: until `CALL enable_logging(storage = 'stdout')` switches back, its log holds only this log type, in memory. [ClickHouse query log](../../../integrations/databases/clickhouse.md#clickhouse-query-log) shows the rows it records.

```sql
CALL enable_logging('ClickHouseQueryLog', storage = 'memory');
SELECT id, val FROM analytics.events.pageviews ORDER BY id;
SELECT query, duration_ms FROM sdb_logs_parsed('ClickHouseQueryLog');
```

### Changes on the remote

SereneDB reads the columns of a ClickHouse or PostgreSQL table when a query first uses the table, and keeps them for all sessions. A table or a column that is added on the remote later is found once a query names it. `SELECT *` returns an added column once the kept columns are older than the server's `max_staleness`, or after this call:

```sql
CALL sdb_clear_server_cache('analytics');
```

Without an argument, `sdb_clear_server_cache()` does the same for every server the role may use. Changes made through the server are seen at once.

When the type of a column has changed on the remote, the next statement that reads or updates the column, or inserts into it in PostgreSQL, fails with an error such as `the type of column "price" of "public.sales" has changed`, SQLSTATE `0A000`, and changes nothing. Run it again, it uses the new type then. A condition that runs on the remote uses the new type at once, without an error, when the statement returns no value of the column.

A transaction asks an Iceberg catalog for the current state of each table it uses. With `max_staleness`, it takes a state that is not older than that without asking.

### Transactions

A transaction can read from any number of servers, and it can [write to one](./transactions.md). PostgreSQL commits the changes when the transaction commits. An Iceberg catalog gets them at the `COMMIT`. ClickHouse makes each change as its statement runs, and `ROLLBACK` does not undo it.

When a remote does not answer the commit, the error is `server "..." did not confirm the commit`, and `server "..." did not confirm the statement` for a change in ClickHouse, both with the SQLSTATE [`08007`](../../error-codes.md). A commit to an Iceberg catalog that you cancel while it is on its way ends with this error too. The changes may be there or not, so check the data before you make them again.

## Read-only SereneDB databases

`serenedb_fdw` attaches a database from the server directory of another SereneDB server — the directory of a stopped server, a copy of it, or a disk snapshot — and serves it read-only. Its tables, views and inverted indexes are queried as usual:

```sql
CREATE SERVER archive FOREIGN DATA WRAPPER serenedb_fdw
  OPTIONS (path '/mnt/snapshots/shop', database 'shop');

SELECT id FROM archive.public.docs WHERE body @@ 'invoice';
```

`path` is required and names the server directory, the directory the other server was started with. `database` names the database to attach and defaults to `postgres`. `ATTACH '<path>' AS archive (TYPE serenedb, READ_ONLY, DATABASE 'shop')` attaches the same database for one session.

A copy of the server directory is complete when it holds `PG_VERSION`, `snapshot`, `wal` and `segments`, which holds the index files of the database's tables and of the inverted indexes on its views. A server started with `--wal_directory` keeps its write-ahead log (WAL) elsewhere: copy it into `wal`. A database whose files are not all there is refused, and the error names the missing file, except for the files in `segments`: a missing or damaged one fails only the queries that read its table or inverted index, and their error names the file. To copy the directory of a running server, take a [backup](../../../operate/backup.md): run `pg_backup_start`, copy `PG_VERSION`, `backups` and `segments`, run `pg_backup_stop`, and write the `labelfile` it returns as `backup_label` in the copy. Such a copy is attached as it was when `pg_backup_start` returned, from the snapshot in `backups` that the label names, without `snapshot` and `wal`.

Tables and inverted indexes are read from the server directory only. A database is refused when one of its tables or inverted indexes is placed in a [tablespace](./create-tablespace.md) other than the database's own. A database created in a tablespace keeps the index files of its tables and indexes in `segments` at the tablespace's location: copy them into the `segments` of the copy to attach it.

### What a read-only database does

- **It shows every committed transaction.** The database reads the other server's WAL, so it holds every transaction that server committed before it stopped or before the copy was taken, also rows still kept in memory there. A copy with a `backup_label` shows the transactions committed before `pg_backup_start` returned.
- **Nothing on disk changes.** The server directory is only read: what the database writes while it serves queries stays in memory, and no compaction or other maintenance runs on it.
- **Writes are refused.** `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `COPY ... FROM` fail with `cannot write to foreign table "docs"`. `TRUNCATE`, `ALTER`, `DROP`, `CREATE INDEX`, `REINDEX` and a `VACUUM` with an option, such as `VACUUM (COMPACT_TABLE) archive.public.docs`, fail with `"archive.public.docs" belongs to the directory of another instance and is read only`. Other DDL, `nextval` and `es_refresh` fail as well. A plain `VACUUM` of one of its tables succeeds. Jobs and subscriptions of the database do not run.
- **It is one database.** A view of the database reads the same relations as on the other server, whatever has their names in this server. One that reads a relation of another database or of a foreign server fails when it is queried, with an error such as `relation "billing.public.invoices" does not exist`.
- **`USAGE` on the server is the only privilege checked on the database's own objects.** Owners and grants recorded in the directory belong to the other server's roles and are not used. `has_table_privilege` and the other privilege functions report every privilege on the database's own objects. The system catalogs in its `pg_catalog` and `information_schema` keep the privileges they have in any database.
- **`DROP SERVER` only detaches.** It never removes files from the directory.

### Many readers or one writer

The server directory's `PG_VERSION` file is locked shared by every foreign server and attachment that reads it, and exclusively by the server that owns the directory, so the two exclude each other:

- Any number of read-only attachments, in one server or in several, can read the same server directory at once.
- `CREATE SERVER` fails while a server runs on the server directory.
- A server does not start while its server directory is attached read-only, in this server or another.
- A server never attaches its own server directory read-only, also through a symbolic link, a hard-linked copy or another mount of the same files.

The lock is taken when the server is created or attached, and after a restart by the first query that uses it. `DROP SERVER`, `DETACH` and `sdb_clear_server_cache()` release it.

The lock is the file system's: on a file system without file locks nothing detects a running server, so attach a copy, a disk snapshot or the directory of a stopped server there.

`CREATE SERVER` refuses a server directory:

- of a running server, the attaching server included,
- without `PG_VERSION` or `snapshot`, or with a damaged `snapshot`,
- without a database of the given name,
- of a database with a table or an inverted index placed in a tablespace other than the database's own, or
- missing the directory of the database's tables and inverted indexes.

## Restarts and lost connections {#persistence-and-boot-replay}

A foreign server is stored in the catalog, so it survives a restart — including an unclean one. SereneDB connects when a query uses the server, so queries work after a restart without any further statement:

```sql
CREATE SERVER analytics FOREIGN DATA WRAPPER clickhouse_fdw
  OPTIONS (host 'clickhouse.internal', port '8123', database 'events');
-- restart serened, then:
SELECT count(*) FROM analytics.events.pageviews;   -- still works
```

An unreachable remote does not keep SereneDB from starting. Queries through its server fail with an error such as `could not connect to server "analytics": ...`, and work again when the remote is back.

## `DROP SERVER`

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

`DROP SERVER` removes the server. Its name is free at once, also for a `CREATE SERVER` in the same transaction:

```sql
DROP SERVER analytics;
```

After the drop the server is gone from `pg_foreign_server` and from `SHOW DATABASES`, and querying through it errors. `DROP SERVER IF EXISTS` on a missing server is a no-op.

`RESTRICT` is the default: while a view, a function or a trigger reads through the server, the statement fails with `cannot drop server analytics because other objects depend on it`, and the detail lists them. `CASCADE` drops them together with the server. To connect to another address instead, change the server's options with [`ALTER SERVER`](#alter-server).

### What `DROP SCHEMA` and `DROP DATABASE` do

Foreign servers belong to the instance, not to a database or a schema, so no cascade reaches them:

| Statement | Effect on foreign servers |
|---|---|
| `DROP SCHEMA … CASCADE` | None — servers are untouched and keep serving |
| `DROP DATABASE …` | None — it drops the database's views over a server, not the server |
| `DROP SERVER …` | Removes that server |

```sql
-- The server outlives the schema, cascade or not.
DROP SCHEMA public CASCADE;
SELECT count(*) FROM analytics.events.pageviews;   -- still served
```

## Catalog visibility

`pg_foreign_server` lists the servers of the instance in every database, and what the session attached:

```sql
SELECT srvname FROM pg_foreign_server WHERE srvname = 'analytics';
```

`srvowner` holds the owning role, and `srvoptions` is a `text[]` of `key=value` entries. An option given by an alias has its main name there, such as `dbname` for the `database` of a `postgres_fdw` server. The values are shown as they were given, passwords included:

```sql
SELECT r.rolname, s.srvoptions
FROM pg_foreign_server s JOIN pg_roles r ON s.srvowner = r.oid
WHERE s.srvname = 'analytics';
```

<DocCallout type="attention">

**`pg_foreign_server` is superuser-only.** The options can hold credentials, and their values are shown **verbatim with no redaction**, so the whole catalog is restricted rather than filtered — a non-superuser reading it gets `permission denied for table pg_foreign_server`. This mirrors PostgreSQL's treatment of `pg_user_mapping`, not its world-readable `pg_foreign_server`. For the same reason, `information_schema.foreign_server_options` lists a server's options to the roles that own it or hold `USAGE` on it, but shows `option_value` only to superusers.

</DocCallout>

`pg_foreign_data_wrapper` lists the four wrappers, and `srvfdw` points at the server's one, so psql's `\des` and `\dew` and `information_schema.foreign_servers` show them. The wrappers grant `USAGE` to no role, so only superusers create servers. See [System Table Compatibility](../../system-catalogs/pg-catalog.md).

## Privileges

A foreign server is owned by the role that created it and carries a single privilege, `USAGE`.

| Action | Requirement |
|---|---|
| `CREATE SERVER` | `USAGE` on the foreign-data wrapper, which only superusers hold until one grants it; a server owned by a role without `SUPERUSER` also follows the [rules below](#servers-owned-by-roles-without-superuser) |
| `ALTER SERVER ... OPTIONS` and `RENAME TO` | Ownership of the server, or superuser |
| `ALTER SERVER ... OWNER TO` | Ownership of the server, the right to `SET ROLE` to the new owner, and `USAGE` on the server's foreign-data wrapper for the new owner; superusers need none of these. A new owner without `SUPERUSER` makes the server follow the [rules below](#servers-owned-by-roles-without-superuser) |
| `DROP SERVER` | Ownership of the server, or superuser |
| Reading and writing through the server, and creating, changing and dropping schemas and tables there | `USAGE` on the server (owner and superusers exempt) |
| `iceberg_snapshots`, `iceberg_metadata`, `iceberg_column_stats`, `iceberg_partition_stats`, `iceberg_table_properties`, `iceberg_schema_properties`, `iceberg_scan_plan` and `iceberg_view_metadata` on the server's tables, views and schemas | `USAGE` on the server |
| `set_iceberg_table_properties`, `remove_iceberg_table_properties`, `iceberg_rollback_to_snapshot`, `iceberg_rewrite_data_files`, `set_iceberg_schema_properties` and `remove_iceberg_schema_properties` | `USAGE` on the server |
| `iceberg_load_table_response` | Superuser: it returns the storage credentials the catalog hands out |
| `GRANT` / `REVOKE USAGE` | Ownership, `WITH GRANT OPTION`, or superuser |

The remote decides what the server's login may do there: SereneDB knows no owners and grants of remote tables, so `USAGE` lets a role do everything that login can.

The Iceberg property functions work only on tables and schemas in an Iceberg catalog. `remove_iceberg_table_properties` and `remove_iceberg_schema_properties` take a list of keys, remove all of them and ignore keys that are absent.

`USAGE` is checked at query time, so granting and revoking it takes effect on the next statement:

```sql
GRANT USAGE ON FOREIGN SERVER analytics TO analyst;
REVOKE USAGE ON FOREIGN SERVER analytics FROM analyst;
```

Without it, a query through the server fails as if there were no such server: `relation "analytics.events.clicks" does not exist`, with the detail `There is no database or server "analytics" here.` `USAGE` is the only privilege the object accepts — `GRANT SELECT ON FOREIGN SERVER …` is rejected as an invalid privilege type.

A superuser lets another role create servers by granting `USAGE` on a wrapper, and `pg_foreign_data_wrapper.fdwacl` shows the grant. Like the servers, it counts in every database. The role owns the servers it creates, and revoking the grant stops it from creating more without touching existing ones:

```sql
GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO etl;
REVOKE USAGE ON FOREIGN DATA WRAPPER postgres_fdw FROM etl;
```

Without the grant, `CREATE SERVER` fails with `permission denied for foreign-data wrapper postgres_fdw`. A role holding a wrapper grant can create servers that connect to any host its options name, so grant it only to roles trusted with that.

### Servers owned by roles without `SUPERUSER`

A server whose owner is not a superuser connects only with what its own options give:

- Its wrapper is `postgres_fdw`. A `serenedb_fdw` server opens files on the server, an `adbc_fdw` server loads a driver library into SereneDB, an `iceberg_fdw` server reads with the server's storage credentials and ClickHouse does not tell a `clickhouse_fdw` server whether it checked the password, so only a superuser owns one.
- Its options set a `password`; without one the statement fails with `password is required`. A `postgres_fdw` server also requires the remote to authenticate with that password (password, MD5 or SCRAM authentication), so a remote that lets the connection in without asking for it refuses the connection.
- Its options are only connection settings: `host`, `hostname`, `port`, `database`, `dbname`, `user`, `username` and `password`, and also `hostaddr`, `connect_timeout`, `client_encoding`, `options`, `application_name`, the `keepalives` settings, `tcp_user_timeout`, `sslmode`, `sslnegotiation`, `sslcompression`, `sslsni`, the protocol version bounds, `target_session_attrs`, `load_balance_hosts`, `channel_binding`, `read_only`, `max_staleness` and the [options](../../../integrations/databases/postgresql.md#postgresql-attach-options) that say how SereneDB uses the connection, such as `schema` or `isolation_level`. Any other option, such as `secret`, `uri` or one naming a file on the server, fails with `permission denied to use option`.
- No [secret](../../../data/object-storage/credentials.md), the unnamed default ones included, and no environment variable of the server fills in its options.

These rules are checked when the server is created, when `ALTER SERVER` changes its options, when `ALTER SERVER ... OWNER TO` or `REASSIGN OWNED` hands it to such a role, when its owner loses `SUPERUSER`, and each time SereneDB connects. A change of the owner does not connect by itself: a remote that refuses the connection under the rules for the changed owner fails the next query through the server.

<DocCallout type="tip">

A server and its grants are the same in every database. A session connected to any of them can name the server, and needs `USAGE` on it there too.

</DocCallout>

## Differences from PostgreSQL

- **No `USER MAPPING`.** Credentials live in the server's `OPTIONS` or in a secret, and the same login serves every authorized role, the way a ClickHouse connection is normally shared. `CREATE USER MAPPING` and `DROP USER MAPPING` are syntax errors; per-role remote identities are not available.
- **No `CREATE FOREIGN TABLE`.** Remote tables are reached through the server's catalog (`server.schema.table`), discovered live, rather than declared one by one.
- **A server belongs to the instance**, not to a database, and shares its set of names with the databases.
- **There is no `CREATE OR REPLACE SERVER`**, and `ALTER SERVER` has no `VERSION` clause.
- **No `CREATE FOREIGN DATA WRAPPER`.** The wrappers are built in.
- **`pg_foreign_server` is superuser-only**, and its option values are unredacted (see above).
- **`CREATE SERVER` and `ALTER SERVER ... OPTIONS` connect eagerly**, so they fail on an unreachable remote instead of deferring the error to first use.

## See also

- [`ATTACH` and `DETACH`](./attach.md) — the alternative for one session
- [`GRANT`](./grant.md) · [`REVOKE`](./revoke.md) · [Privileges](../../../operate/security/privileges.md)
- [Query other databases](../../../integrations/databases/index.md), with the pages on [PostgreSQL](../../../integrations/databases/postgresql.md) and [ClickHouse](../../../integrations/databases/clickhouse.md)
- [Indexing External Data](../../../search/files-and-data-lakes.md) — building a search index over a foreign server's tables
