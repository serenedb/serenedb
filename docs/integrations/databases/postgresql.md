---
redirect_from:
    - /docs/sql/statements/attach/postgres
    - /docs/cookbook/database_integration/postgres
title: "Query and sync PostgreSQL tables from SereneDB"
sidebar_label: PostgreSQL
description: "Attach a PostgreSQL database to query, join and write its tables from SereneDB. Keep tables in sync with a subscription, or copy a database once."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Attach a PostgreSQL database to query, join and write its tables from SereneDB. To keep PostgreSQL tables in SereneDB, subscribe to a publication or copy the database once.

PostgreSQL support is built into SereneDB. Queries read the tables on the PostgreSQL server, so nothing is exported or copied first.

## Attach a PostgreSQL database {#attach-a-database}

`ATTACH` with `TYPE postgres` connects to a PostgreSQL database by its [connection string](#connection-string):

<SqlLogicTest id="integrations/databases/postgresql_pgscan/attach" />

Any PostgreSQL-compatible database attaches the same way, not only PostgreSQL itself. That includes another SereneDB server, since SereneDB speaks the PostgreSQL protocol.

Without `TYPE postgres`, `ATTACH` fails with `cannot tell what "host=localhost ..." is`. A connection string that starts with `postgres:`, such as `'postgres:host=localhost dbname=shop'`, needs no `TYPE`.

The tables of the attached database are named `pg.<schema>.<table>`. These statements create a table on the PostgreSQL server and read it back:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/query" />

A query can join PostgreSQL tables with SereneDB tables:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/join_local" />

`ATTACH` and `DETACH` need a superuser. An attachment belongs to the session that made it: other sessions don't see it, and it ends with the session. To keep the connection for all sessions and across restarts, and to let other roles use it, [create a foreign server](#keep-the-connection-with-create-server).

## PostgreSQL ATTACH options

The options follow `TYPE postgres` in the parentheses. `READ_ONLY` attaches a database that SereneDB reads and never changes:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/read_only" />

[`CREATE SERVER`](../../reference/sql/statements/create-server.md) takes the same options in `OPTIONS`, with each value as a string, such as `read_only 'true'`:

| Option | Meaning | Default |
| --- | --- | --- |
| `READ_ONLY` | Statements that change the database fail with `server "..." is read-only`. | off |
| `SECRET` | The name of a [`postgres` secret](../../data/object-storage/credentials.md#postgres-secrets) that gives the options the statement leaves out. | the unnamed `postgres` secret, if there is one |
| `URI` | A connection URI. An option beside it wins. | |
| `oauth_token` | The bearer token for OAuth authentication. | the environment variable `PGOAUTHTOKEN` of the SereneDB server |
| `isolation_level` | The isolation level of SereneDB's transactions on PostgreSQL: `'read committed'`, `'repeatable read'` or `'serializable'`. | `'repeatable read'` |
| `remote` | `true` treats the server as remote and `false` as local, see [LIMIT queries on remote servers](#remote-servers). | remote, unless the connection goes to a loopback address or a Unix socket |
| `schema` | The schema that SereneDB lists, and that names without a schema mean after `USE`. `ATTACH` also takes a list, such as `['shop', 'stock']`, whose first one is the default. | all schemas, with `public` as the default |
| `max_staleness` | How old the columns of a table may be before SereneDB reads them again, such as `'10 minutes'`. See [Changes on the remote](../../reference/sql/statements/create-server.md#changes-on-the-remote). | no limit |
| `max_connections` | The most connections that stay open between queries. The parts of a parallel scan don't go over it. A transaction that finds none free opens one more and closes it after its use. | 1.5 times the number of CPU cores, from 4 to 32 |
| `idle_timeout` | How long an unused connection stays open. `'0 seconds'` sets no limit. | `'1 minute'` |
| `max_lifetime` | How old a connection may be to be used again. `'0 seconds'` sets no limit. | no limit |
| `use_text_protocol` | `true` reads rows as text with plain queries, and writes them with `INSERT` statements instead of `COPY`. It is slower and works with more systems that speak the PostgreSQL protocol. | `auto`: `true` for a server that reports a version below 9 |
| `use_binary_copy` | Writes rows in the binary format of `COPY`. With `false`, they are written in its text format. | `true` |
| `use_information_schema_introspection` | Reads the schemas, tables and columns from the standard `information_schema` views. Use it for databases that speak the PostgreSQL protocol without having its catalog, such as Spanner or Redshift. | `false` |

Attachments and servers with the same options, except `READ_ONLY` and `max_staleness`, share their connections. [`ALTER SERVER`](../../reference/sql/statements/create-server.md#alter-server) changes an option of a server or of an attachment.

## PostgreSQL connection string {#connection-string}

The connection string is a list of `key=value` pairs separated by spaces, such as `host=pg.internal port=5432 dbname=shop user=app`, or a URI, such as `postgresql://app:secret@pg.internal:5432/shop?sslmode=require`. `ATTACH`, `postgres_scan` and `CREATE SUBSCRIPTION` take the same keys:

- `host`, `hostaddr` and `port` may list several servers, tried in order, or in random order with `load_balance_hosts=random`; `target_session_attrs` skips servers in the wrong state. A `host` starting with `/` is the directory of a Unix-domain socket, and without `host` or `hostaddr` the connection goes to the socket in `/tmp`. `port` defaults to `5432`.
- `user`, `password`, `dbname`, `application_name`, `fallback_application_name`, `options`, `client_encoding` and `connect_timeout`; `keepalives`, `keepalives_idle`, `keepalives_interval`, `keepalives_count` and `tcp_user_timeout` for the TCP connection.
- `passfile` and `service`, read like libpq reads `~/.pgpass` and `pg_service.conf`. An option the string does not set comes from the environment of the server process (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD` and the other libpq variables); `user` defaults to the operating system user that runs SereneDB, and `dbname` to `user`.
- `sslmode` (`prefer` by default), `sslnegotiation`, `sslrootcert`, `sslcert`, `sslkey`, `sslpassword`, `sslcertmode`, `sslcrl`, `sslcrldir`, `sslsni`, `ssl_min_protocol_version` and `ssl_max_protocol_version`, with the meanings they have for a [subscription](../../reference/sql/statements/create-subscription.md#create-subscription).
- `require_auth`, `channel_binding`, `requirepeer`, `min_protocol_version` and `max_protocol_version`.

The server may require `trust`, `password`, `md5`, `scram-sha-256` or OAuth authentication; the OAuth bearer token comes from the option [`oauth_token`](#postgresql-attach-options). GSSAPI and Kerberos are not supported: `gssencmode=require` fails, and `krbsrvname`, `gsslib`, `gssdelegation`, the `oauth_*` options, `sslcompression` and `sslkeylogfile` are accepted and ignored.

A subscription connects with other defaults. Without `user`, it connects with the name of the role that owns the subscription. It reads `~/.pgpass` and the `PG*` environment variables only when that role is a superuser.

These options can also stand beside the connection string, as in `ATTACH 'host=pg.internal' AS pg (TYPE postgres, CONNECT_TIMEOUT 5)`. An option in both places fails with `option "connect_timeout" provided more than once`.

A [`postgres` secret](../../data/object-storage/credentials.md#postgres-secrets) holds these options, so that `ATTACH` and `CREATE SERVER` need no password. The options of the statement win, whether its connection string has `key=value` pairs or is a URI.

## PostgreSQL type mapping {#type-mapping}

The columns of an attached table, and of the result of `postgres_query`, take these types:

| PostgreSQL | SereneDB |
| --- | --- |
| `boolean`, `smallint`, `integer`, `bigint`, `real`, `double precision`, `uuid` | `BOOLEAN`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `UUID` |
| `numeric(p, s)` | `DECIMAL(p, s)`: `DECIMAL(s, s)` for a scale above the precision, `DECIMAL(p - s, 0)` for a negative scale, and at most 38 digits, so `numeric(50, 4)` is `DECIMAL(38, 4)` |
| `numeric` without a precision | `DECIMAL(38, 10)` |
| `text`, `varchar(n)`, `char(n)` | `VARCHAR`, without the trailing spaces PostgreSQL pads a `char(n)` value with |
| `json`, `jsonb` | `JSON` |
| `bytea` | `BLOB` |
| `bit(n)`, `bit varying(n)` | `BIT` |
| `date`, `time`, `time with time zone`, `timestamp`, `timestamp with time zone`, `interval` | the same types |
| `"char"`, `name`, `oid`, `tid`, `xid`, `xid8`, `cid`, `pg_lsn`, `int2vector`, `oidvector`, `refcursor`, `xml`, `money`, `inet`, `cidr`, `macaddr`, `macaddr8` | the same types |
| `point`, `line`, `lseg`, `box`, `path`, `polygon`, `circle` | the same types |
| `int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, `daterange` and their multiranges | the same types; the bounds of a `numrange` are `DECIMAL(18, 3)` |
| arrays | arrays of the element type, one level per dimension |
| enum types | `ENUM` |
| composite types | `STRUCT` with the type's fields |
| PostGIS `geometry` | `GEOMETRY`, with the column's SRID as its CRS |
| pgvector `vector(n)`, `halfvec(n)` | `FLOAT[n]` in a column of a table, so distance functions and [vector indexes](../../search/vector-search.md) take it as it is; elsewhere `VARCHAR`, like the types without a size |
| `regclass` and the other `reg*` types, `aclitem`, `tsvector`, `tsquery`, domains and any other type | `VARCHAR`, holding PostgreSQL's text output of the value |

A `numeric` value with more digits after the point than its `DECIMAL` is rounded; one with more digits before the point, or an infinite one, fails the query. A `NaN` reads as `NULL` while [`pg_numeric_nan_as_null`](../../reference/settings.md#database-connectors) is on, the default, and fails the query otherwise.

`INSERT` and `UPDATE` write each value as the PostgreSQL type of its column. A `DECIMAL` keeps every digit of its scale, so a `numeric` value read as `DECIMAL(38, 10)` and written back shows ten digits after the point. `CREATE TABLE`, also with `AS`, `ALTER TABLE … ADD COLUMN` and `CREATE TYPE` give each column or field the PostgreSQL type that maps to its type in the table above, so an `INET` column becomes `inet` and an `INET[]` column `inet[]`. `BIT` becomes `bit varying`, in arrays too, so a value of any length keeps all its bits. Types PostgreSQL lacks become the nearest one: `TINYINT` becomes `smallint`; `UTINYINT`, `USMALLINT` and `UINTEGER` become `bigint`; `UBIGINT` becomes `numeric(20, 0)`; `HUGEINT` becomes `double precision`; `TIMESTAMP_S`, `TIMESTAMP_MS` and `TIMESTAMP_NS` become `timestamp`. An unnamed `STRUCT` or `ENUM` cannot be created this way, and any other type becomes `varchar`.

SereneDB keeps the columns of a PostgreSQL table from the first query that uses it. When the type of a column has changed in PostgreSQL, the first statement that uses the column fails, and the next one uses the new type. See [Changes on the remote](../../reference/sql/statements/create-server.md#changes-on-the-remote).

## Write to PostgreSQL tables {#write-to-the-attached-database}

`INSERT`, `UPDATE` and `DELETE` change the tables of an attached database on the PostgreSQL server:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/write" />

`DESCRIBE` and `sdb_columns()` show the default expressions reported by PostgreSQL. Those expressions may include PostgreSQL casts and functions. A table you copy with `COPY FROM DATABASE` keeps its rows but not these defaults.

PostgreSQL fills in the columns that an `INSERT`, `MERGE` or `INSERT … ON CONFLICT` leaves out, and those given as `DEFAULT`, also in `UPDATE … SET c = DEFAULT`: with the default, identity or stored generated value that it computes for each row. An explicit `NULL` stays `NULL`. In a `VALUES` list, `DEFAULT` for a column with a default must be in every row or in none.

PostgreSQL also checks `ON CONFLICT`. It finds the conflict of a row whose key has a left-out column, and `excluded.c` of a left-out column is its default. That holds for clauses made of columns, constants, comparisons, `+`, `-`, `*`, `||`, `AND`, `OR`, `NOT`, `IS NULL`, `IN`, `COALESCE` and `CASE`. For a clause with any other expression, such as a function call, SereneDB looks for the conflicts. Then the `INSERT` has to give each column of the key a value, and the `excluded.c` of a left-out column with a default can be read only as `SET c = excluded.c`. When several rows of one `INSERT` have the same key, `DO UPDATE` uses the last of them.

`CREATE`, `ALTER`, `DROP` and `COMMENT ON` for schemas, tables, views, indexes and types work on an attached database too, and change the objects on the PostgreSQL server. `RETURNING` is not supported there.

`CREATE`, `ALTER` and `DROP` on an attached PostgreSQL database take effect within the transaction. After `ROLLBACK`, or after a `COMMIT` that PostgreSQL refuses, the next query sees the original objects and columns again.

## Read one table with `postgres_scan` {#scan-a-single-table}

`postgres_scan` reads one table without attaching its database. It takes a connection string, a schema and a table name, and needs a superuser:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/scan_one_table" />

## Keep the connection with CREATE SERVER

A foreign server stores the connection in the catalog. It survives restarts, and `GRANT USAGE` on it lets other roles query it. Its name works like the name of an attached database:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/create_server" />

[CREATE SERVER](../../reference/sql/statements/create-server.md) describes its options and privileges.

## LIMIT queries on remote servers {#remote-servers}

A query that keeps a few rows of a large PostgreSQL table reads less data from a remote server. It reads the columns it sorts and filters by for every row, and its other columns only for the rows it keeps. This applies to these queries when they keep at most [`late_materialization_lookup_max_rows`](../../reference/settings.md#query-execution-and-the-optimizer) rows, 2048 by default:

- `ORDER BY ... LIMIT k`
- `LIMIT k` after a filter or an `OFFSET`
- `USING SAMPLE k ROWS`

`EXPLAIN` shows it as a `LOOKUP_JOIN` with `Key: ctid`. The rows come from the same snapshot as the rest of the query.

A server is local when the connection goes to a loopback address or a Unix socket, and remote otherwise. A query on a local server reads whole rows in one pass, and so does a query on a remote server in these cases:

- The table is a view, a foreign table, or a partitioned or inherited table.
- The attachment has `isolation_level 'read committed'` or `use_text_protocol true`.
- The transaction has changed the table.

The `remote` option of `ATTACH` and `CREATE SERVER` overrides the choice: `(TYPE postgres, remote true)` treats the server as remote, and `remote false` as local.

## Copy a PostgreSQL table once

`CREATE TABLE ... AS` copies the rows of a PostgreSQL table into a SereneDB table. The copy stays as it is when the PostgreSQL table changes later:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/copy_table" />

To keep the copy in sync with PostgreSQL, [subscribe to a publication](#subscribe-to-a-postgresql-publication) instead.

## Search a table that stays in PostgreSQL {#search}

An [inverted index](../../search/index.md) on a view searches the text and the vectors of a PostgreSQL table. SereneDB stores the index and reads the rows it finds from PostgreSQL, where a role that can only read the table is enough. It works on a server and in the [SereneDB shell](../../reference/cli/serenedb-shell.md):

<SqlLogicTest id="integrations/databases/postgresql_pgscan/search" />

A column of pgvector's type `vector(n)` or `halfvec(n)` goes into the same index with `embedding hnsw (metric = 'cosine')`, see [vector search](../../search/vector-search.md).

The index finds what the table had when it was built. `REINDEX INDEX products_idx` builds it again. In the shell it is kept in memory, and is gone when the shell ends. [External databases](../../search/files-and-data-lakes.md#external-databases) describes such an index in full.

## Subscribe to a PostgreSQL publication

A subscription keeps SereneDB tables in sync with PostgreSQL tables. SereneDB copies the rows the tables hold when the subscription starts, then applies each change that commits on PostgreSQL.

The PostgreSQL server needs:

- `wal_level = logical` in its configuration. Changing it takes a restart of PostgreSQL.
- A publication with the tables to replicate.
- A user with the `REPLICATION` attribute and `SELECT` on those tables, for the subscription to connect as.

The first copy of the rows needs PostgreSQL 15 or later. On PostgreSQL, create a table and a publication for it:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/publication" />

In SereneDB, create the subscription. With `create_tables = true` it creates the table too, with the same schema, name and columns:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscribe" />

To choose the column types yourself, leave out `create_tables` and create the table before the subscription, with the same schema, name and column names. Its column types must hold the published values, and it may have more columns.

A change that commits on PostgreSQL after that, such as this row, arrives in the SereneDB table:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/new_row" />

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscribed_rows" />

A subscription belongs to the SereneDB database it is created in. Creating one needs the `pg_create_subscription` role and `CREATE` on that database. [CREATE SUBSCRIPTION](../../reference/sql/statements/create-subscription.md) describes its options, such as `copy_data` and `binary`.

## Keep a subscription running

`pg_subscription_rel` shows the state of each table of a subscription: `i` while it waits for its first copy, and `r` once SereneDB applies its changes:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscription_status" />

`pg_stat_subscription_stats` counts the errors of each subscription:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/subscription_errors" />

`pg_stat_subscription` shows the position of the last change each subscription received and applied, and when it last heard from PostgreSQL.

When a change fails to apply, for example on a duplicate key, SereneDB retries it every `wal_retrieve_retry_interval`, 5 seconds by default. With the `disable_on_error` option, the subscription is disabled instead. Fix the cause, then run `ALTER SUBSCRIPTION shop_sub ENABLE`. A superuser can skip the failed transaction with `ALTER SUBSCRIPTION ... SKIP`.

With `create_tables = true`, the subscription follows the publication. A table you add to the publication on PostgreSQL is created and copied with its first change, and a table the subscription created gets the columns you add on PostgreSQL. [Tables the subscription creates](../../reference/sql/statements/create-subscription.md#created-tables) lists what it follows.

Without `create_tables`, the tables in SereneDB stay as you made them. To add a column, add it to the SereneDB table first, then to the PostgreSQL table. A change with a column the SereneDB table lacks fails to apply until the column is added there.

To replicate one more table, add it to the publication on PostgreSQL and create it in SereneDB. Then run `ALTER SUBSCRIPTION shop_sub REFRESH PUBLICATION`, which copies its rows.

SereneDB applies each PostgreSQL transaction once. After a restart, a subscription continues from the last change it applied. A server restored from a backup starts with its subscriptions disabled, see [Restoring from a backup](../../reference/sql/statements/create-subscription.md#restoring-from-a-backup).

While a subscription is disabled or can't connect, PostgreSQL keeps the WAL that the subscription's replication slot needs, and its disk use grows. Drop a subscription you no longer need. `DROP SUBSCRIPTION` also drops its replication slot on PostgreSQL:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/drop_subscription" />

## Detach a PostgreSQL database {#detach}

`DETACH` closes the connection and removes the attachment:

<SqlLogicTest id="integrations/databases/postgresql_pgscan/detach" />

## See also

- [Query other databases](./index.md)
- [ATTACH and DETACH](../../reference/sql/statements/attach.md)
- [CREATE SERVER](../../reference/sql/statements/create-server.md)
- [CREATE SUBSCRIPTION](../../reference/sql/statements/create-subscription.md)
- [Run PostgreSQL's analytical queries and searches in SereneDB](./pg-serenedb.md)
- [Move PostgreSQL full-text search to SereneDB](../../get-started/migration/postgresql-full-text-search.md)
