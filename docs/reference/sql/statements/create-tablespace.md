---
redirect_from:
    - /docs/sql/statements/create_tablespace
title: CREATE TABLESPACE
description: "Place tables and whole databases on another disk or in S3 or Azure Blob Storage with CREATE TABLESPACE, and rename or drop a tablespace."
split: headings
sidebar_position: 21
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A tablespace is a named location for files: a local directory, a prefix in an S3 bucket or an S3-compatible store, or a prefix in an Azure Blob Storage container. Tables, inverted indexes on views and whole databases can be placed in a tablespace, so that their files live on a faster disk, a larger one, or an object store.

## Examples

Create a tablespace on a local disk:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_001" />

Put a table in it:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_002" />

Put an inverted index on a view in it:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_003" />

Put every table and every inverted index on a view that a session creates in it, unless `CREATE` names another tablespace:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_004" />

See where each object is placed:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_005" />

## Syntax

```sql
CREATE TABLESPACE name [ OWNER { new_owner | CURRENT_ROLE | CURRENT_USER | SESSION_USER } ] LOCATION 'location'
```

- `name`: the tablespace's name. Names starting with `pg_` are reserved for the built-in tablespaces.
- `OWNER`: the role that owns the tablespace; the role running the statement by default.
- `LOCATION`: an absolute path of a local directory, or an object store URL such as `s3://bucket/prefix` or `az://container/prefix`.

Only a superuser can create a tablespace. `CREATE TABLESPACE` cannot run inside a transaction block. With `enable_external_access` off, the location must be inside `allowed_directories`; tablespaces created before keep working.

## Locations

A location is kept in normal form, with backslashes read as slashes, repeated and trailing slashes dropped and `.` and `..` resolved: `LOCATION 's3://bucket//prefix/'` is `s3://bucket/prefix` and `LOCATION '/mnt/nvme\serenedb/'` is `/mnt/nvme/serenedb`. One tablespace at a time can use a location:

```text
ERROR:  tablespace location "/mnt/nvme/serenedb" is already used by tablespace "fast"
```

The directory of a server, this one or another, is refused as well, whichever path or URL leads to it, and so are WAL directories and temporary directories. Their [`OWNER` files](../../../operate/upgrades.md#owner-files) say what they are for. On an object store, a prefix with the `snapshot` of a server is refused also without that file, since a server that handed its directory over removes it:

```text
ERROR:  tablespace location "/mnt/nvme/link" is the directory of this server
DETAIL:  Its OWNER file names the server 019adf3b6c5e4f0a2b1c3d4e5f607182.
HINT:  Use another location.
```

The directory is created when it does not exist, on an object store as an empty object named after the location with a trailing slash, and with it `segments` inside it, the directory that holds the index files of everything placed in the tablespace. On a local disk both are created with mode `700`, which lets only the operating-system user of `serened` open them; a location that exists keeps the permissions it has. A flush into a tablespace whose `segments` directory was removed fails until the directory is there again. The server reads and writes nothing above the location, so a secret whose scope is the location is enough; `CREATE TABLESPACE` fails when the store cannot be reached or the credentials do not allow reading, listing and writing the location. A location with a `segments` directory in its path, such as one inside the files of another tablespace or of the server directory, is refused:

```text
ERROR:  tablespace location "/mnt/nvme/serenedb/segments/inside" is inside the files of a tablespace
```

A location belongs to one server: `CREATE TABLESPACE` writes an `OWNER` file there that names the server's id and the tablespace's oid, and another server's `CREATE TABLESPACE` on that location is refused, since the index files of two servers would share names. Another tablespace of the same server can't use the location either, also when it names it by another path or URL, such as through a symbolic link or with `s3a://` instead of `s3://`. On a local disk the running server also keeps `OWNER` locked, so a second process can't use the location at the same time:

```text
ERROR:  tablespace location "/mnt/nvme/serenedb" belongs to another server
DETAIL:  Its OWNER file names the server 019adf3b6c5e4f0a2b1c3d4e5f607182.
HINT:  Use another location, or remove this one once no server uses it.
```

`DROP TABLESPACE` removes `OWNER` once the index files of the objects dropped from the tablespace are gone, which frees the location for any server. At every start a server checks `OWNER` in the location of each of its tablespaces on a local disk and locks it, and after a crash also in the locations on an object store. It writes `OWNER` again where it is missing, and does not start when another server owns one of those locations or holds its lock.

A `memory://` location is refused, since files there are lost when the server stops:

```text
ERROR:  tablespace location cannot be in memory
DETAIL:  Files under memory:// are lost when the server stops.
```

An object store URL has to name a bucket or a container:

```text
ERROR:  tablespace location must name a bucket or container
```

The server reaches an object store location with the credentials of a persistent secret whose scope covers its normal form:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_011" />

See [Index Storage](../../../operate/storage.md) for the credentials, the caching and the requests that index files on an object store cost.

On S3, the parts of an upload that the server stops in the middle of stay in the bucket, unlisted and billed, until the upload is aborted: give the bucket a lifecycle rule that aborts incomplete multipart uploads.

A local location has to exist on the server's machine at the same path for as long as the tablespace holds files.

A [backup](../../../operate/backup.md) copies only the server directory, so `pg_backup_start` fails while a tablespace other than `pg_default` and `pg_global` exists.

The built-in tablespaces are always there:

| Tablespace | Location |
| ---------- | -------- |
| `pg_default` | the server directory; where objects go when nothing names another tablespace |
| `pg_global` | reserved; nothing can be placed in it |

`pg_tablespace` lists the tablespaces and `pg_tablespace_location(oid)` returns a tablespace's location, an empty string for the built-in ones:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_006" />

`pg_tablespace_size(name)` or `pg_tablespace_size(oid)` returns the bytes of a tablespace's files, which psql's `\db+` shows: for `pg_default` the files of the tables and indexes in the server directory, for `pg_global` the catalog that all databases share. On an object store each call costs a listing of the tablespace's directory.

## Placing objects

`TABLESPACE name` places a new object in a tablespace:

| Statement | Placed in the tablespace |
| --------- | ------------------------ |
| `CREATE TABLE ... TABLESPACE name` | the files of the table and of its indexes |
| `CREATE TABLE ... TABLESPACE name AS query` | the same, for a table created from a query |
| `CREATE INDEX ... ON view USING inverted (...) [WITH (...)] TABLESPACE name` | the files of an inverted index on a view |
| `CREATE DATABASE name [WITH] TABLESPACE [=] name` | by default, the tables of the database and its inverted indexes on views |

An object created without `TABLESPACE` goes to the tablespace that the `default_tablespace` setting names, and when that is empty, to the tablespace of its database. `default_tablespace` takes the name of an existing tablespace; a tablespace dropped while a session names it is skipped.

An index on a table is stored with the table, so it takes no `TABLESPACE` clause, and `default_tablespace` does not apply to it:

```text
ERROR:  an index on a table is stored with the table and cannot be placed in a tablespace
```

A temporary table and its indexes are kept in memory: they take no `TABLESPACE` clause, and `default_tablespace` does not apply to them:

```text
ERROR:  temporary objects cannot be placed in a tablespace
```

A table in a database other than a SereneDB database, such as an attached PostgreSQL database, takes no `TABLESPACE` clause:

```text
ERROR:  TABLESPACE is not supported for tables in a postgres catalog
```

Create a database in a tablespace:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_007" />

`pg_class.reltablespace` is the tablespace of a table or an inverted index, `0` for the tablespace of its database, and an index on a table shows the table's; `pg_database.dattablespace` is the tablespace of a database. An object stays in its tablespace for its whole life: moving it to another tablespace is not supported.

## Privileges

Placing an object in a tablespace other than its database's needs the `CREATE` privilege on the tablespace, which the owner and superusers hold:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_008" />

`has_tablespace_privilege` checks it. The built-in tablespaces cannot be granted on, renamed or given to another owner; `CREATE` on `pg_default` is held by superusers only, and every role can place objects in the tablespace of their database.

## ALTER TABLESPACE

```sql
ALTER TABLESPACE name RENAME TO new_name
ALTER TABLESPACE name OWNER TO { new_owner | CURRENT_ROLE | CURRENT_USER | SESSION_USER }
```

Renaming a tablespace or changing its owner needs ownership of it. The objects in a tablespace stay where they are when it is renamed:

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_009" />

## DROP TABLESPACE

```sql
DROP TABLESPACE [ IF EXISTS ] name
```

Only the owner of a tablespace, or a superuser, can drop it, and only when it is empty: no database was created in it and no table or inverted index is placed in it.

Dropping a tablespace removes no files: each object that was in it removed its own files when it was dropped, once the transactions that began before that drop ended. If the server crashes before they are gone, it removes them when it starts again, and then the location's `OWNER`. Empty directories stay at the location, on an object store as the empty objects that stand for them, and a new tablespace can use the location at once. `DROP TABLESPACE` cannot run inside a transaction block.

When one transaction places an object in a tablespace while another drops the tablespace, the one that commits second fails with `could not serialize access due to concurrent update` (SQLSTATE `40001`), as with any object that another depends on, and the files of an object that fails this way are removed. A drop that begins after the placement has committed fails with `tablespace "name" is not empty`.

<SqlLogicTest id="reference/sql/statements/create-tablespace/example_010" />

## See also

- [Index Storage](../../../operate/storage.md) — object store credentials, caching and requests
- [CREATE DATABASE](./create-database.md)
- [CREATE INDEX](./create-index.md)
