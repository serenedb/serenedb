---
title: PostgreSQL
description: "Attach a PostgreSQL database with ATTACH and a connection string, then read, write and join its tables in SereneDB queries."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB can attach an entire PostgreSQL database — no extra setup required. Provide a [PostgreSQL connection string](https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING) and the `TYPE postgres` option, and every table in the PostgreSQL database becomes queryable as if it were a regular SereneDB catalog — so you can join live PostgreSQL rows against your local search and analytics in a single query. For the general `ATTACH` and `DETACH` syntax, see [ATTACH AND DETACH](./index.md).

<DocCallout type="tip">
This works with any PostgreSQL-compatible database, not just PostgreSQL itself. Because SereneDB speaks the PostgreSQL wire protocol, you can also attach another SereneDB instance the same way — point the connection string at it and query its tables alongside your local data.
</DocCallout>

Attach a PostgreSQL database using a connection string:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_001" />

Query a table from the attached database using its fully qualified name:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_002" />

Attach a PostgreSQL database in read only mode:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_003" />

Detach the PostgreSQL database:

<SqlLogicTest id="sql/statements/attach/postgres_pgscan/example_004" />

Once attached, the PostgreSQL database behaves like any other catalog: its tables can be read, written and joined against your local data.

## Connection string

The connection string is a libpq connection string, in keyword/value form (`host=pg.internal port=5432 dbname=shop user=app`) or as a URI (`postgresql://app:secret@pg.internal:5432/shop?sslmode=require`), with the same options as the `CONNECTION` of [`CREATE SUBSCRIPTION`](../create_subscription/index.md#create-subscription):

- `host`, `hostaddr` and `port` may list several servers, tried in order, or in random order with `load_balance_hosts=random`; `target_session_attrs` skips servers in the wrong state. A `host` starting with `/` is the directory of a Unix-domain socket, and without `host` or `hostaddr` the connection goes to the socket in `/tmp`.
- `user`, `password`, `dbname`, `application_name`, `fallback_application_name`, `options`, `client_encoding` and `connect_timeout`; `keepalives`, `keepalives_idle`, `keepalives_interval`, `keepalives_count` and `tcp_user_timeout` for the TCP connection.
- `passfile` and `service`, read like libpq reads `~/.pgpass` and `pg_service.conf`. An option the string does not set comes from the environment of the server process (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD` and the other libpq variables); `user` defaults to the user the server runs as, and `dbname` to `user`.
- `sslmode`, `sslnegotiation`, `sslrootcert`, `sslcert`, `sslkey`, `sslpassword`, `sslcertmode`, `sslcrl`, `sslcrldir`, `sslsni`, `ssl_min_protocol_version` and `ssl_max_protocol_version`, with the meanings they have for a subscription.
- `require_auth`, `channel_binding`, `requirepeer`, `min_protocol_version` and `max_protocol_version`.

The server may require `trust`, `password`, `md5`, `scram-sha-256` or OAuth authentication; the OAuth bearer token comes from the [`pg_oauth_token`](../../../configuration/overview.md#database-connectors) setting. GSSAPI and Kerberos are not supported: `gssencmode=require` fails, and `krbsrvname`, `gsslib`, `gssdelegation`, the `oauth_*` options, `sslcompression` and `sslkeylogfile` are accepted and ignored.

## Type mapping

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
| `regclass` and the other `reg*` types, `aclitem`, `tsvector`, `tsquery`, domains and any other type | `VARCHAR`, holding PostgreSQL's text output of the value |

A `numeric` value with more digits after the point than its `DECIMAL` is rounded; one with more digits before the point, or an infinite one, fails the query. A `NaN` reads as `NULL` while [`pg_numeric_nan_as_null`](../../../configuration/overview.md#database-connectors) is on, the default, and fails the query otherwise.

`INSERT` and `UPDATE` write each value as the PostgreSQL type of its column. A `DECIMAL` keeps every digit of its scale, so a `numeric` value read as `DECIMAL(38, 10)` and written back shows ten digits after the point. `CREATE TABLE … AS` creates each column with the PostgreSQL type that maps to the column's type in the table above, so an `INET` column becomes `inet` and an `INET[]` column `inet[]`. Types PostgreSQL lacks become the nearest one: `TINYINT` becomes `smallint`; `UTINYINT`, `USMALLINT` and `UINTEGER` become `bigint`; `UBIGINT` becomes `numeric(20, 0)`; `HUGEINT` becomes `double precision`; `TIMESTAMP_S`, `TIMESTAMP_MS` and `TIMESTAMP_NS` become `timestamp`. An unnamed `STRUCT` or `ENUM` cannot be created this way, and any other type becomes `varchar`.

## Remote servers

A query that keeps only some rows of a PostgreSQL table — `ORDER BY … LIMIT k`, a `LIMIT k` after a filter or an `OFFSET`, or `USING SAMPLE k ROWS`, with `k` up to [`late_materialization_lookup_max_rows`](../../../configuration/overview.md#query-execution-and-the-optimizer) — reads the columns it sorts and filters by for every row, and its other columns only for the rows it keeps, found by their `ctid` (a `LOOKUP_JOIN` with `Key: ctid` in the plan). This is done only for a remote server; a local server sends the whole rows in one pass.

A server is local when the connection goes to a loopback address or through a unix socket. The `remote` option of `ATTACH` overrides that: `ATTACH '…' AS pg (TYPE postgres, remote true)` treats the server as remote, `remote false` as local.

The rows are read again only from a plain table — not a view, a foreign table, or a partitioned or inherited table — on an attachment whose `isolation_level` is not `READ COMMITTED`, and they come from the same snapshot as the rest of the query.
