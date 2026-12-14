---
redirect_from:
    - /docs/releases/storage-compatibility
title: Storage compatibility
description: "Check which SereneDB releases can read data written by other releases before you upgrade or downgrade, and what the server directory contains."
split: page
sidebar_position: 10
---

# Storage compatibility

This page describes which SereneDB releases can read the server directory, meaning the server's snapshot, its write-ahead log (WAL) and the index files of its tables and inverted indexes, written by other releases.

Index files hold the rows of tables and the documents of inverted indexes. They follow these rules:

- **Newer release, older index:** a release reads index files written by earlier releases since the last break.
- **Older release, newer index:** an older release reads an index file written by a newer one as long as the file uses no feature the older release lacks. Otherwise the older release refuses to open it; it never reads it wrongly. The server still starts: the queries that read a file it refuses fail, their error names the file and why it cannot be read, and the files are left as they are.
- **Breaks:** a release that can't read index files from earlier releases says so in its release notes, together with the steps to move affected tables and indexes to it.
- **Integrity:** each segment has a segment file (`.seg`) that holds the metadata of its column file (`.col`) and its index file (`.idx`), with a CRC32C checksum of the whole segment file, and the snapshot and the WAL record every file of the segment with its size. Opening a segment file verifies its size and its checksum, so a damaged segment file makes the segment fail to open. Opening any other file of a segment verifies only its size. The data of the column file, the index file, the postings (`.doc`, `.pos`, `.pay`) and the norms (`.nrm`) have no checksum: damage there is not detected, and queries on that table or index can return wrong results.

The WAL holds every committed transaction of the server: the changes to the catalog, meaning the definitions of roles, tablespaces, databases, schemas, tables, text search dictionaries, foreign servers, indexes, sequences and persistent secrets, and the rows written to tables until their tables write them into index files. It follows these rules:

- **Newer release, older WAL:** a release reads a WAL written by earlier releases since the last break.
- **Older release, newer WAL:** an older release reads a WAL written by a newer one as long as the WAL uses no feature the older release lacks. Otherwise the older release refuses it; it never reads it wrongly. A text search dictionary or an index definition that uses an option the older release does not know is refused the same way.
- **Breaks:** a release that can't read a WAL written by earlier releases says so in its release notes.
- **Integrity:** every WAL record records a CRC32C checksum. A record cut off by a crash at the end of the WAL is dropped when the server starts. The server replays the WAL when it starts, so a record whose checksum does not match, or an intact record that the release cannot read, stops the server from starting; its log names the file and the error.
- **Foreign servers:** a server keeps the options it was created with. An option that a later release adds takes its default for servers created before it. If the connector no longer accepts an option a server has, that server fails to connect at startup and the error is logged; the rest of the server starts, and the foreign server can be dropped and created again.

## Server directory

A server keeps its state in its server directory, the directory it is started with:

- `snapshot`: the catalog and the state of every table as of a position in the WAL. A new snapshot replaces the file whole: it is written beside it as `snapshot.tmp` and renamed over it, so a crash leaves either the previous snapshot or the new one. A snapshot records the storage version it was written in, and a release refuses a snapshot of another version.
- `wal/`: the WAL of the commits after the snapshot, in files of 16 MiB named by their position in the WAL, 16 hexadecimal digits, the next one prepared ahead. Each file records the storage version it was written in, and a release refuses a WAL file of another version. The `--wal_directory` flag keeps the WAL in another directory, for example on a faster disk. Wherever it is, the WAL directory holds an `OWNER` file with the server's id and an id of the directory itself, locked while the server runs, so that no second server writes the same WAL and a server never replays the WAL of another one.
- `segments/`: the index files of every table and every inverted index on a view, of every database, side by side. Each file is named `<number>.<kind>`: a number, 16 hexadecimal digits that the server never gives twice, and the kind of data the file holds. The snapshot and the WAL record which files each table and index uses, with the storage version each segment was written in; a release refuses to start on segments of another version, and its log names them. `sdb_metrics` counts the files in `num_files`.
- `backups/`: the snapshot that a running [backup](./backup.md) keeps, removed when the backup stops or, after a crash, when the server starts again. While it is there, the segment files it uses stay in `segments/`.
- `locations`: the tablespace locations whose `OWNER` names the server. The location of a dropped tablespace stays in it until the files of the objects dropped from it are gone, so a start after a crash still finds them.
- `pg_hba.conf`: the [client authentication rules](./security/client-authentication.md#the-hba-ruleset) that `SET hba` writes, unless the `--hba_config` flag names another file.
- `pg_ident.conf`: the [user name maps](./security/client-authentication.md#user-name-maps) that `SET sdb_ident` writes, unless the `--ident_config` flag names another file.
- `global/` and `PG_VERSION`: the files PostgreSQL backup tools look for; see [Backup](./backup.md). A running server holds an exclusive lock on `PG_VERSION`, so that a second server does not start on the same server directory, and a read-only attachment through `serenedb_fdw` holds a shared one, so that neither starts while the other has the directory.
- `temp/`: temporary files of queries that spill to disk, removed at every start, and, in `temp/external_file_cache/`, copies of blocks of object store files, one file each, named by 32 hexadecimal digits, which the server reads again after a restart. The `--temp_directory` flag moves them to another directory, which must not be the WAL directory. Wherever it is, the temporary directory holds an `OWNER` file with the server's id, locked while the server runs; a server that finds another server's id there removes that server's temporary files and copies first. Other files in the directory are left alone.

Every server has an id of 128 bits: the time the server was created, in milliseconds, followed by random bits. `snapshot` keeps it, and a local server directory's `global/pg_control` holds its first 64 bits as the PostgreSQL system identifier. Messages and flags write ids as 32 hexadecimal digits.

A [tablespace](../reference/sql/statements/create-tablespace.md) keeps the index files of the tables and indexes placed in it in `<location>/segments/`, and `<location>/OWNER` holds the id of the server the location belongs to; on a local disk the running server keeps it locked, so a location can't also be the server's WAL or temporary directory. A table or an index can be placed only in a location whose `segments` directory exists. On an object store, the location and `segments` are also empty objects named after them with a trailing slash, which the store's console shows as folders.

The snapshot, the WAL and `segments/` hold everything a server needs when it starts again except the authentication rules and the tables and indexes placed in tablespaces, so a copy of the server directory needs `pg_hba.conf` and the location of every tablespace as well. `temp/` holds nothing a server needs when it starts again. Another server reads a database of the server directory with [`serenedb_fdw`](../reference/sql/statements/create-server.md#read-only-serenedb-databases).

Dropping a table or an index, or the database that holds it, removes its files once no query uses them any more, in the tablespace that holds it. If the server stops before that or in the middle of it, or crashes while an object is being created, it removes the segment files that no table or index uses when it starts again, also in the location of a dropped tablespace, whose `OWNER` it then removes; a file whose name is not a segment's is left as it is.

A server started on a server directory without a snapshot creates a new server there and writes its first snapshot before it accepts connections. The `--require_existing` flag refuses to start instead, for a deployment that must never start an empty server over a directory it failed to mount or name. A server directory that holds segments but no snapshot is refused. A server also refuses to start when its snapshot needs WAL files that are missing, or when the `segments` directory of a tablespace that holds a table or an index is missing; its log names the directory and the object. A missing location of a tablespace that holds nothing, or one without its `segments` directory, only leaves a warning in the log, and no table or index can be placed there until `segments` exists. A start never creates it: an empty location may be a mount point whose disk is not mounted, where new files would vanish once the disk is back. Create `segments` in a location that was recreated empty: the first table or index placed there then writes the location's `OWNER`, as a start does, so no other server takes the location. A missing file of a table or an index fails the queries that read it, and the error names the file.

A server that stopped cleanly starts without listing `segments/`.

### On an object store

The server directory can be an object store prefix, such as `s3://bucket/prefix`, read and written with [the server's own credentials](../data/object-storage/credentials.md#the-servers-own-credentials). The snapshot, `segments/` and `pg_hba.conf` are objects there; the WAL and the temporary files stay on a local disk, named by `--wal_directory` and `--temp_directory`, which such a server needs. `PG_VERSION` and `global/` are not written.

Instead of the lock on `PG_VERSION`, the object `OWNER` names the WAL directory that owns the server, by the id in that directory's own `OWNER` file. A start creates the object when it is absent, only if it is still absent when the object is written, continues when it names its own WAL directory, and is refused when it names another one, since that WAL may hold commits the snapshot does not have. The object stays after a crash. When the WAL directory it names is lost for good, with the disk it was on, `--abandon_wal=<its id>`, the id the refusal prints, starts the server from its snapshot with another WAL directory: the commits that only the lost WAL held are lost, and the start removes the segment files nothing uses. The flag has to name the id that `OWNER` holds, so it never takes over a server from a WAL it was not meant for, and the lost WAL directory, should it come back, is refused from then on.

A start that finds no `OWNER` takes the server for its own WAL directory, unless its snapshot needs the WAL that wrote it, or its WAL directory holds commits past the snapshot, such as when someone removed the object while the server was stopped: such a start is refused, since the snapshot alone would lose those commits. A WAL directory that holds only the records a start and a stop write is taken, and one that can't be read is refused. To keep them, write the last 16 bytes of the `OWNER` file of the WAL directory that holds them, the id of that directory, to the `OWNER` object, for example with `tail -c 16 <WAL directory>/OWNER | aws s3 cp - s3://<bucket>/<prefix>/OWNER`, and start the server with that WAL directory. The object holds those 16 bytes, not the id's 32 hexadecimal digits, and is refused as damaged otherwise. When the refusal names the server's own WAL directory, `--abandon_wal=<the id it prints>` drops what it holds instead: the server starts from its snapshot and clears that WAL directory.

For the meaning of version numbers and release lines, see [Versioning](../resources/releases/versioning.md).
