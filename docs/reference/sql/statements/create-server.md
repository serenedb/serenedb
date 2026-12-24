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

The difference from [`ATTACH`](./attach.md) is persistence and access control. An attachment lasts until `DETACH` or a restart of the server, and only superusers can query it. A foreign server is **catalog DDL**: it survives restart, re-connects automatically on boot, has an owner, and is protected by `USAGE` privileges.

| | [`ATTACH`](./attach.md) | `CREATE SERVER` |
|---|---|---|
| Survives restart | No — attach again after a restart | Yes — replayed on boot |
| Credentials | In the connection string | In the server's `OPTIONS` |
| Owner | None | The creating role |
| Access control | Superusers only | `USAGE` on the server |
| Catalog visibility | `SHOW DATABASES` | `pg_foreign_server` + `SHOW DATABASES` |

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

The wrapper name selects the connector. Four are implemented:

| `FOREIGN DATA WRAPPER` | Connects to |
|---|---|
| `clickhouse_fdw` | [ClickHouse](../../../integrations/databases/clickhouse.md), over its HTTP interface |
| `iceberg_fdw` | An Iceberg REST catalog; its options and authentication are on [Iceberg Catalog Authentication](../../../data/formats/iceberg.md) |
| `postgres_fdw` | [PostgreSQL](../../../integrations/databases/postgresql.md), over the wire protocol |
| `serenedb_fdw` | A database in the server directory of another SereneDB server, read-only; see [Read-only SereneDB databases](#read-only-serenedb-databases) |

Any other wrapper name is rejected at `CREATE SERVER` time.

### Server names

A server name is a **bare identifier** — servers are not schema-qualified, so `CREATE SERVER a.b` is a syntax error rather than a server named `a.b`. Reserved keywords must be quoted (`CREATE SERVER "select" …`).

The name is also the **attach alias**, and that alias is instance-wide: it shares a namespace with SereneDB databases and with the aliases created by `ATTACH`. Two servers cannot share a name, and a server cannot take the name of an existing database.

### `OPTIONS`

`OPTIONS` is a list of `key 'value'` pairs. Keys are identifiers — unquoted or quoted, and normalized to lower case, so `"PASSWORD"` and `password` are the same key. Values are always **single-quoted strings**, including numeric ones like `port '8123'`.

Common keys of ClickHouse and PostgreSQL servers:

| Option | Aliases | Meaning |
|---|---|---|
| `host` | `hostname` | Remote host |
| `port` | | Remote port |
| `user` | `username` | Remote role |
| `password` | `passwd` (ClickHouse) | Password for that role |
| `database` | `dbname`, `db` (ClickHouse) | Remote database |
| `secure` (ClickHouse) | `ssl` (ClickHouse) | Use TLS; PostgreSQL has `sslmode` for it |

A `postgres_fdw` server passes keys beyond this list on to its PostgreSQL connection, so a connection parameter such as `sslpassword` or `connect_timeout` can be set the same way. A `postgres_fdw` server owned by a superuser takes its connection options from a persistent [`postgres` secret](../../../data/object-storage/credentials.md#postgres-secrets) that its option `secret` names. An option the connector does not recognize fails `CREATE SERVER`, such as `Unrecognized ClickHouse connection option "sslpassword"` from `clickhouse_fdw`. A `clickhouse_fdw` server connects to the HTTP port of ClickHouse, `8123` by default and `8443` with `secure`, where the server certificate is checked as `enable_curl_server_cert_verification` and `ca_cert_file` say. It also takes `compression` (`lz4`, the default, `zstd` or `none`), which compresses the rows sent in both directions, and takes every option it leaves out from the unnamed `clickhouse` [secret](../../../data/object-storage/credentials.md#clickhouse-secrets), when there is one.

Values are stored verbatim and are not parsed further, so a value containing spaces (`password 'pass word'`) round-trips intact.

### Connectivity is validated eagerly

`CREATE SERVER` connects to the remote **before** persisting anything. If the connection fails — wrong host, unknown role, bad password — the statement raises the connector's error and leaves behind neither a catalog row nor an attachment:

```sql
-- Rejected: no such role on the remote. Nothing is persisted.
CREATE SERVER orders FOREIGN DATA WRAPPER postgres_fdw
  OPTIONS (host 'pg.internal', port '5432', database 'shop', user 'nosuchrole');
```

This makes a successful `CREATE SERVER` a positive statement about reachability, not just a recorded intention.

### `IF NOT EXISTS`

`IF NOT EXISTS` makes the statement a no-op when the current database has a server of that name. The check happens **before** the connection attempt, so the `OPTIONS` of a skipped `CREATE SERVER` are never applied — an existing server is not reconfigured by re-running `CREATE SERVER IF NOT EXISTS` with different options. When the name belongs to a database, an `ATTACH` alias or a server of another database, the statement fails with `Failed to attach database: database with name "..." already exists`.

<DocCallout type="attention">

There is no `CREATE OR REPLACE SERVER`, and `ALTER SERVER` only changes the owner. To change a server's options, `DROP SERVER` and create it again.

</DocCallout>

## Querying through a server

A server behaves as a catalog. Reference remote objects with the server name in the catalog position:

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

## Read-only SereneDB databases

`serenedb_fdw` attaches a database from the server directory of another SereneDB server — the directory of a stopped server, a copy of it, or a disk snapshot — and serves it read-only. Its tables, views and inverted indexes are queried as usual:

```sql
CREATE SERVER archive FOREIGN DATA WRAPPER serenedb_fdw
  OPTIONS (path '/mnt/snapshots/shop', database 'shop');

SELECT id FROM archive.public.docs WHERE body @@ 'invoice';
```

`path` is required and names the server directory, the directory the other server was started with. `database` names the database to attach and defaults to `postgres`. `ATTACH '<path>' AS archive (TYPE serenedb, READ_ONLY, DATABASE 'shop')` attaches the same database until `DETACH` or a restart of the server.

A copy of the server directory is complete when it holds `PG_VERSION`, `snapshot`, `wal` and `segments`, which holds the index files of the database's tables and of the inverted indexes on its views. A server started with `--wal_directory` keeps its write-ahead log (WAL) elsewhere: copy it into `wal`. A database whose files are not all there is refused, and the error names the missing file, except for the files in `segments`: a missing or damaged one fails only the queries that read its table or inverted index, and their error names the file. To copy the directory of a running server, take a [backup](../../../operate/backup.md): run `pg_backup_start`, copy `PG_VERSION`, `backups` and `segments`, run `pg_backup_stop`, and write the `labelfile` it returns as `backup_label` in the copy. Such a copy is attached as it was when `pg_backup_start` returned, from the snapshot in `backups` that the label names, without `snapshot` and `wal`.

Tables and inverted indexes are read from the server directory only. A database is refused when one of its tables or inverted indexes is placed in a [tablespace](./create-tablespace.md) other than the database's own. A database created in a tablespace keeps the index files of its tables and indexes in `segments` at the tablespace's location: copy them into the `segments` of the copy to attach it.

### What a read-only database does

- **It shows every committed transaction.** The database reads the other server's WAL, so it holds every transaction that server committed before it stopped or before the copy was taken, also rows still kept in memory there. A copy with a `backup_label` shows the transactions committed before `pg_backup_start` returned.
- **Nothing on disk changes.** The server directory is only read: what the database writes while it serves queries stays in memory, and no compaction or other maintenance runs on it.
- **Writes are refused.** `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `MERGE`, other DDL and `nextval` fail as on any read-only attachment. `CREATE INDEX`, `REINDEX` and `es_refresh` on an object of the database fail with `it is attached read-only`, and so does `VACUUM` with an option, such as `VACUUM (COMPACT_TABLE) archive.public.docs`. A plain `VACUUM` of one of its tables succeeds. Jobs and subscriptions of the database do not run.
- **Names resolve in this server.** A view of the database reads the relations it names without a database from the database itself; a relation it names with a database, its own name included, is read from the database of that name in this server.
- **`USAGE` on the server is the only privilege checked on the database's own objects.** Owners and grants recorded in the directory belong to the other server's roles and are not used, so a view of the database reads with the privileges of the role that runs the query: a table outside the database that the view reads needs that role's `SELECT`. `has_table_privilege` and the other privilege functions report every privilege on the database's own objects. The system catalogs in its `pg_catalog` and `information_schema` keep the privileges they have in any database.
- **`DROP SERVER` only detaches.** It never removes files from the directory.

### Many readers or one writer

The server directory's `PG_VERSION` file is locked shared by every read-only attachment and exclusively by the server that owns the directory, so the two exclude each other:

- Any number of read-only attachments, in one server or in several, can read the same server directory at once.
- `CREATE SERVER` fails while a server runs on the server directory.
- A server does not start while its server directory is attached read-only, in this server or another.
- A server never attaches its own server directory read-only, also through a symbolic link, a hard-linked copy or another mount of the same files.

The lock is the file system's: on a file system without file locks nothing detects a running server, so attach a copy, a disk snapshot or the directory of a stopped server there.

`CREATE SERVER` refuses a server directory:

- of a running server, the attaching server included,
- without `PG_VERSION` or `snapshot`, or with a damaged `snapshot`,
- without a database of the given name,
- of a database with a table or an inverted index placed in a tablespace, or
- missing the directory of one of the database's tables or inverted indexes.

## Persistence and boot replay

A foreign server is stored in the catalog, so it survives a restart — including an unclean one. On boot, SereneDB replays its foreign servers and re-connects each one, so queries through the server work again without any re-`ATTACH`:

```sql
CREATE SERVER analytics FOREIGN DATA WRAPPER clickhouse_fdw
  OPTIONS (host 'clickhouse.internal', port '8123', database 'events');
-- restart serened, then:
SELECT count(*) FROM analytics.events.pageviews;   -- still works
```

If a remote is unreachable at boot, SereneDB starts without connecting that server and logs a warning. The catalog row remains, but queries fail with `schema "analytics.public" does not exist`, also after the remote returns. Restart SereneDB while the remote is reachable to connect it again.

A remote that goes away while SereneDB runs needs no restart: queries through the server fail with a connection error and work again when the remote is back.

## `DROP SERVER`

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

`DROP SERVER` removes the catalog row **and**, when its transaction commits, detaches the live connection, so the name is reusable from then on. In the transaction that dropped it, a `CREATE SERVER` of the same name fails with `database with name "..." already exists`:

```sql
DROP SERVER analytics;
```

After the drop the server is gone from `pg_foreign_server` and from `SHOW DATABASES`, and querying through it errors. `DROP SERVER IF EXISTS` on a missing server is a no-op.

`RESTRICT` is the default. `CASCADE` is accepted for PostgreSQL compatibility; because nothing in SereneDB can depend on a foreign server — there are no user mappings and no foreign tables — the two behave the same.

### What `DROP SCHEMA` and `DROP DATABASE` do

Foreign servers are children of the **database**, not of a schema (matching PostgreSQL, whose `pg_foreign_server` has no namespace column). That determines which cascades reach them:

| Statement | Effect on foreign servers |
|---|---|
| `DROP SCHEMA … CASCADE` | None — servers are untouched and keep serving |
| `DROP DATABASE …` | Removes the database's servers and detaches their connections |
| `DROP SERVER …` | Removes that server and detaches it |

```sql
-- The server outlives the schema, cascade or not.
DROP SCHEMA public CASCADE;
SELECT count(*) FROM analytics.events.pageviews;   -- still served
```

## Catalog visibility

Created servers appear in `pg_foreign_server`, scoped to the current database:

```sql
SELECT srvname FROM pg_foreign_server WHERE srvname = 'analytics';
```

`srvowner` holds the owning role, and `srvoptions` is a `text[]` of `key=value` entries in no particular order, with the keys in lower case:

```sql
SELECT r.rolname, s.srvoptions
FROM pg_foreign_server s JOIN pg_roles r ON s.srvowner = r.oid
WHERE s.srvname = 'analytics';
```

<DocCallout type="attention">

**`pg_foreign_server` is superuser-only.** Because server `OPTIONS` carry credentials, and option values are shown **verbatim with no redaction**, the whole catalog is restricted rather than filtered — a non-superuser reading it gets `permission denied for table pg_foreign_server`. This mirrors PostgreSQL's treatment of `pg_user_mapping`, not its world-readable `pg_foreign_server`. For the same reason, `information_schema.foreign_server_options` lists a server's options to the roles that own it or hold `USAGE` on it, but shows `option_value` only to superusers.

</DocCallout>

`pg_foreign_data_wrapper` lists the four wrappers, and `srvfdw` points at the server's one, so psql's `\des` and `\dew` and `information_schema.foreign_servers` show them. The wrappers grant `USAGE` to no role, so only superusers create servers. See [System Table Compatibility](../../system-catalogs/pg-catalog.md).

## Privileges

A foreign server is owned by the role that created it and carries a single privilege, `USAGE`.

| Action | Requirement |
|---|---|
| `CREATE SERVER` | `USAGE` on the foreign-data wrapper in the current database, which only superusers hold until one grants it; a server owned by a role without `SUPERUSER` also follows the [rules below](#servers-owned-by-roles-without-superuser) |
| `ALTER SERVER ... OWNER TO` | Ownership of the server, the right to `SET ROLE` to the new owner, and `USAGE` on the server's foreign-data wrapper for the new owner; superusers need none of these. A new owner without `SUPERUSER` makes the server follow the [rules below](#servers-owned-by-roles-without-superuser) |
| `DROP SERVER` | Ownership of the server, or superuser |
| Reading and writing through the server | `USAGE` on the server (owner and superusers exempt) |
| `iceberg_snapshots`, `iceberg_metadata`, `iceberg_column_stats`, `iceberg_partition_stats`, `iceberg_table_properties`, `iceberg_schema_properties`, `iceberg_scan_plan` and `iceberg_view_metadata` on the server's tables, views and schemas | `USAGE` on the server |
| `set_iceberg_table_properties`, `remove_iceberg_table_properties`, `iceberg_rollback_to_snapshot`, `iceberg_rewrite_data_files`, `set_iceberg_schema_properties` and `remove_iceberg_schema_properties` | Superuser: they change the table or schema as `ALTER` does, which needs its owner, and the server's tables and schemas have none |
| `iceberg_load_table_response` | Superuser: it returns the storage credentials the catalog hands out |
| `GRANT` / `REVOKE USAGE` | Ownership, `WITH GRANT OPTION`, or superuser |

The Iceberg property functions work only on tables and schemas in an Iceberg catalog. `remove_iceberg_table_properties` and `remove_iceberg_schema_properties` take a list of keys, remove all of them and ignore keys that are absent.

`USAGE` is checked at query time, so granting and revoking it takes effect on the next statement:

```sql
GRANT USAGE ON FOREIGN SERVER analytics TO analyst;
REVOKE USAGE ON FOREIGN SERVER analytics FROM analyst;
```

Without it, a query through the server fails as if the server's tables didn't exist: `Table with name "analytics.events.clicks" does not exist because schema "analytics.events" does not exist`. `USAGE` is the only privilege the object accepts — `GRANT SELECT ON FOREIGN SERVER …` is rejected as an invalid privilege type.

A superuser lets another role create servers by granting `USAGE` on a wrapper; the grant holds in the database where it is made, and `pg_foreign_data_wrapper.fdwacl` shows it. The role owns the servers it creates, and revoking the grant stops new servers without touching existing ones:

```sql
GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO etl;
REVOKE USAGE ON FOREIGN DATA WRAPPER postgres_fdw FROM etl;
```

Without the grant, `CREATE SERVER` fails with `permission denied for foreign-data wrapper postgres_fdw`. A role holding a wrapper grant can create servers that connect to any host its options name, so grant it only to roles trusted with that.

### Servers owned by roles without `SUPERUSER`

A server whose owner is not a superuser connects only with what its own options give:

- Its wrapper is `postgres_fdw`. A `serenedb_fdw` server opens files on the server, an `iceberg_fdw` server reads with the server's storage credentials and ClickHouse does not tell a `clickhouse_fdw` server whether it checked the password, so only a superuser owns one.
- Its options set a `password`; without one the statement fails with `password is required`. A `postgres_fdw` server also requires the remote to authenticate with that password (password, MD5 or SCRAM authentication), so a remote that lets the connection in without asking for it refuses the connection.
- Its options are only connection settings: `host`, `hostname`, `port`, `database`, `dbname`, `user`, `username` and `password`, and also `hostaddr`, `connect_timeout`, `client_encoding`, `options`, `application_name`, the `keepalives` settings, `tcp_user_timeout`, `sslmode`, `sslnegotiation`, `sslcompression`, `sslsni`, the protocol version bounds, `target_session_attrs`, `load_balance_hosts`, `channel_binding`, `schema`, `isolation_level` and `use_text_protocol`. Any other option, such as `secret` or one naming a file on the server, fails with `permission denied to use option`.
- No [secret](../../../data/object-storage/credentials.md), the unnamed default ones included, fills in its options.

These rules are checked when the server is created, when `ALTER SERVER ... OWNER TO` or `REASSIGN OWNED` hands it to such a role, when its owner loses `SUPERUSER`, and each time SereneDB starts. When the owner of a server changes between a superuser and another role, or the owner gains or loses `SUPERUSER`, the statement reconnects the server under the rules for its new owner and fails if the server cannot connect under them; rolling the transaction back restores the previous connection.

`ALTER SERVER ... OWNER TO` hands a server to another role:

```sql
ALTER SERVER analytics OWNER TO etl;
```

<DocCallout type="tip">

The `USAGE` check is enforced wherever the server is referenced, including from a **different database**. The attach alias is instance-wide, so a session connected elsewhere can name the same foreign catalog — and needs `USAGE` there too.

</DocCallout>

## Differences from PostgreSQL

- **No `USER MAPPING`.** Credentials live in the server's `OPTIONS` and one shared connection serves every authorized role, the way a ClickHouse connection is normally shared. `CREATE USER MAPPING` and `DROP USER MAPPING` are syntax errors; per-role remote identities are not available.
- **No `CREATE FOREIGN TABLE`.** Remote tables are reached through the server's catalog (`server.schema.table`), discovered live, rather than declared one by one.
- **`ALTER SERVER` supports only `OWNER TO`, and there is no `CREATE OR REPLACE SERVER`.** Drop and recreate to change options, in two transactions: a `CREATE SERVER` of the name a `DROP SERVER` in the same transaction removed fails until that transaction has committed.
- **No `CREATE FOREIGN DATA WRAPPER`.** The wrappers are built in.
- **`pg_foreign_server` is superuser-only**, and its option values are unredacted (see above).
- **`CREATE SERVER` connects eagerly**, so it fails on an unreachable remote instead of deferring the error to first use.

## See also

- [`ATTACH` and `DETACH`](./attach.md) — the alternative that lasts until `DETACH` or a restart
- [`GRANT`](./grant.md) · [`REVOKE`](./revoke.md) · [Privileges](../../../operate/security/privileges.md)
- [Query other databases](../../../integrations/databases/index.md), with the pages on [PostgreSQL](../../../integrations/databases/postgresql.md) and [ClickHouse](../../../integrations/databases/clickhouse.md)
- [Indexing External Data](../../../search/files-and-data-lakes.md) — building a search index over a foreign server's tables
