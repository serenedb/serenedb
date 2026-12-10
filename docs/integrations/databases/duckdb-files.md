---
redirect_from:
    - /docs/sql/statements/attach/duckdb
    - /docs/cookbook/file_formats/read_duckdb
    - /docs/cookbook/network_cloud_storage/duckdb_over_https_or_s3
    - /docs/stable/guides/file_formats/read_duckdb
    - /docs/guides/network_cloud_storage/duckdb_over_https_or_s3
    - /docs/preview/guides/network_cloud_storage/duckdb_over_https_or_s3
    - /docs/stable/guides/network_cloud_storage/duckdb_over_https_or_s3
title: DuckDB database files
description: "Open DuckDB database files from SereneDB: attach a file to query and change its tables, or read one table with read_duckdb, also from S3."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Open DuckDB database files from SereneDB. Attach a file to query and change its tables, or read one table with `read_duckdb`, also from S3 or over HTTPS.

## Attach a DuckDB file

`ATTACH` opens a DuckDB file, and creates it when it doesn't exist. Without `AS`, the database takes the name of the file without its extension, here `shop`:

<SqlLogicTest id="integrations/databases/duckdb_files/attach" />

`AS` sets another name. `IF NOT EXISTS` skips the statement when the name is taken, and `OR REPLACE` detaches the database of that name first:

<SqlLogicTest id="integrations/databases/duckdb_files/attach_as" />

`USE` makes the file the current database, so its tables need no prefix:

<SqlLogicTest id="integrations/databases/duckdb_files/use" />

`READ_ONLY` opens the file for reading. Statements that change it fail:

<SqlLogicTest id="integrations/databases/duckdb_files/read_only" />

`DETACH` closes the file:

<SqlLogicTest id="integrations/databases/duckdb_files/detach" />

`ATTACH` and `DETACH` need a superuser. An attachment lasts until `DETACH` or a restart of SereneDB, and only superusers can query it. To keep a file attached across restarts and let other roles query it, [create a foreign server](../../sql/statements/create_server/index.md#duckdb-files) with `duckdb_fdw`.

## DuckDB file options {#options}

The options follow the file name in parentheses:

<SqlLogicTest id="integrations/databases/duckdb_files/block_size" />

| Option | Meaning | Default |
| --- | --- | --- |
| `READ_ONLY` | Statements that change the file fail. | off |
| `BLOCK_SIZE` | The block size of a new file in bytes, a power of two from 16384 to 262144. | 262144 |
| `ROW_GROUP_SIZE` | The number of rows in a row group of a new file. | 122880 |
| `STORAGE_VERSION` | The oldest DuckDB version that opens a new file, see [DuckDB storage versions](#explicit-storage-versions). | `v2.0.0` |
| `ENCRYPTION_KEY` | The key of an encrypted file, see [Encrypted DuckDB files](#database-encryption). | |
| `ENCRYPTION_CIPHER` | The AES mode of a new encrypted file: `GCM` or `CTR`. | `GCM` |
| `RECOVERY_MODE` | `no_wal_writes` skips the write-ahead log. Writes get faster, and a crash loses the changes since the last checkpoint. | |

## DuckDB storage versions {#explicit-storage-versions}

A new file gets the newest DuckDB storage version, which DuckDB 2.0 and later open. `STORAGE_VERSION` writes a format that older DuckDB versions open too:

<SqlLogicTest id="integrations/databases/duckdb_files/storage_version" />

The `tags` column of `sdb_databases()` shows the storage version of each attached file. A DuckDB file takes only DuckDB storage versions, and `ATTACH` refuses SereneDB's own, such as `sdb_latest`. A SereneDB database is created with [CREATE DATABASE](../../sql/statements/create_database/index.md).

A DuckDB file holds only what DuckDB reads, so DuckDB opens the file too. A statement that would store more fails at commit:

- stored generated columns
- partial indexes and index operator classes
- views with `security_invoker`
- `ALTER TABLE ... ADD UNIQUE` and `ALTER COLUMN ... SET COMPRESSION`
- renaming an index, a schema or a sequence

A table that has an index can't be renamed, and neither can its columns. Objects in a DuckDB file have no owner and no privileges, so `GRANT`, `REVOKE` and `OWNER TO` fail on them. Constraint names, and the link between a `SERIAL` column and its sequence, are lost when the file is closed.

## Encrypted DuckDB files {#database-encryption}

`ENCRYPTION_KEY` creates an encrypted file, or opens one. The encryption is AES with a 256-bit key in GCM mode, and it covers the file, its write-ahead log and its temporary files:

<SqlLogicTest id="integrations/databases/duckdb_files/encryption" />

Opening the file without its key fails with `Cannot open encrypted database "..." without a key`, and opening it with another key fails with `Wrong encryption key used to open the database file`.

`ENCRYPTION_CIPHER 'CTR'` uses CTR mode:

<SqlLogicTest id="integrations/databases/duckdb_files/encryption_ctr" />

The encryption doesn't meet the [NIST cryptographic standards](https://csrc.nist.gov/projects/cryptographic-standards-and-guidelines).

## Read a table with `read_duckdb` {#reading-a-specific-table}

`read_duckdb` reads one table of a file without attaching it. `table_name` names the table:

<SqlLogicTest id="integrations/databases/duckdb_files/read_duckdb" />

## Read a table from many DuckDB files {#reading-from-multiple-databases}

A glob pattern reads the same table from every file it matches:

<SqlLogicTest id="integrations/databases/duckdb_files/read_glob" />

## Read a DuckDB file with one table {#reading-from-databases-with-a-single-table}

`table_name` is optional when the file has one table. A file with more tables fails with an error that lists them:

<SqlLogicTest id="integrations/databases/duckdb_files/read_single" />

A file whose name ends in `.duckdb` or `.db` can also follow `FROM` directly:

<SqlLogicTest id="integrations/databases/duckdb_files/from_file" />

## Remote DuckDB files {#remote-files-http--s3}

`ATTACH` and `read_duckdb` open files on S3 and over HTTPS. A remote file opens read-only.

### DuckDB files on S3 {#attaching-to-a-database-over-the-s3-api}

With [S3 credentials](../../cookbook/network_cloud_storage/s3_import.md#credentials-and-configuration) set up, a file attaches by its `s3://` URL:

<SqlLogicTest id="integrations/databases/duckdb_files_s3/attach_s3" />

`read_duckdb` reads a table of a file on S3 the same way:

<SqlLogicTest id="integrations/databases/duckdb_files_s3/read_duckdb_s3" />

Files on Google Cloud Storage attach by their `gs://` URL, see [Google Cloud Storage](../../cookbook/network_cloud_storage/gcs_import.md#attaching-to-a-database).

### DuckDB files over HTTPS {#attaching-to-a-database-over-https}

A file on a web server attaches by its URL, such as `ATTACH 'https://example.com/stations.duckdb' AS stations`.

## Limitations of DuckDB files {#limitations}

- `read_duckdb` reads tables. A view in the file can't be read with it: attach the file instead.
- A file on S3 or over HTTPS opens read-only.

## See also

- [Query other databases](./index.md)
- [ATTACH and DETACH](../../sql/statements/attach/index.md)
- [CREATE SERVER](../../sql/statements/create_server/index.md#duckdb-files)
