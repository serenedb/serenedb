---
redirect_from:
    - /docs/operations/backup
title: Backup and restore
description: "Take a backup of a running SereneDB server with pg_backup_start and pg_backup_stop, then restore it. Volume snapshots and pgBackRest work too."
split: headings
sidebar_position: 6
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB provides PostgreSQL compatible low level backup functions `pg_backup_start` and `pg_backup_stop`. Between the two calls you can copy the whole server directory with any file copy tool, or use PostgreSQL compatible backup tool like [pgBackRest](#pgbackrest). The server keeps accepting reads and writes the whole time. The backup contains every transaction that committed before `pg_backup_start` returned and none that committed after. On storage with crash-consistent snapshots, a [volume snapshot](#volume-snapshots) of the running server is a backup too.

Differences from PostgreSQL:

- One backup at a time, owned by the session that started it.
- A backup copies only the server directory: `pg_backup_start` fails while a [tablespace](../reference/sql/statements/create-tablespace.md) other than `pg_default` and `pg_global` exists.
- `pg_backup_start` writes a snapshot of everything committed and keeps it in `backups/` until `pg_backup_stop`, together with the segment files it uses; a restore starts from that snapshot. The write-ahead log (WAL) is not part of a backup, so a WAL directory outside the server directory (`--wal_directory`) need not be copied.
- `fast` and `wait_for_archive` are accepted and ignored: `pg_backup_start` always writes its snapshot at once, and there is no WAL archiving.
- Without WAL archiving, the backup tool must be able to take a backup without it; most tools have a flag for this.
- `pg_backup_start` waits for the transactions that are committing at that moment to finish, and holds new commits back while it records the backup position.
- Both functions require a superuser.
- The positions they return, and the ones in the backup label, are not positions in SereneDB's write-ahead log. They only increase, and exist so that PostgreSQL backup tools can work with SereneDB. Do not compare them with other positions, such as the ones subscriptions report.


## Taking a backup

1. Connect as a superuser over the PostgreSQL protocol and start the backup:

   <SqlLogicTest id="operate/backup/start" />

2. Copy the entire server directory, every file and subdirectory, while that session stays open. Files can be copied in any order, and files that change or disappear during the copy are fine: the copy tool has to skip a file that is gone by the time it reads it, as pgBackRest does.

3. In the same session, stop the backup:

   <SqlLogicTest id="operate/backup/stop" hideResult />

4. Store the `labelfile` text next to the copy. A restore needs it.

The backup belongs to the session that started it. `pg_backup_stop` must run in that session, and if the session ends first, the server aborts the backup and logs a warning: the copy taken so far cannot be restored. If `pg_backup_stop` fails, the copy cannot be restored either.

Only one backup runs at a time. A second `pg_backup_start` fails with `a backup is already in progress` and names the session that holds it.

## Restoring

1. Put the copied files into an empty server directory, keeping their layout.
2. Write the `labelfile` text as the file `backup_label` in the top level of that directory.
3. Start the server on it.

With [`--wal_directory`](../reference/cli/serened.mdx), give the restored server a WAL directory of its own. The one of the server that the backup is from is refused, since it may hold commits that are newer than the backup. To restore over it and lose them, start with `--abandon_wal=<id>`, the id that the refusal prints.

At startup the server sees `backup_label`, brings the copy to the state it had when `pg_backup_start` returned, and renames the label to `backup_label.old`: it starts from the snapshot the backup kept, drops the WAL that the copy holds, and removes the segment files that snapshot does not use. If the server stops while doing so, start it again: the restore resumes. A copy without the snapshot the label names is refused.

<DocCallout type="attention">
Never start a file-by-file copy without its `backup_label`. Its files were copied at different moments, the server cannot tell such a copy apart from a server directory that crashed, and it may refuse to start or start on inconsistent data. [Volume snapshots](#volume-snapshots) are taken at one moment and need no label.
</DocCallout>

## Functions

| Function | Returns | Description |
|---|---|---|
| `pg_backup_start(label text, fast boolean DEFAULT false)` | `pg_lsn` | Starts a backup and returns its start position. `label` is written into the backup label. |
| `pg_backup_stop(wait_for_archive boolean DEFAULT true)` | `lsn pg_lsn, labelfile text, spcmapfile text` | Stops the backup started in this session and returns the backup label. `spcmapfile` is always empty. |
| `pg_walfile_name(pg_lsn)` | `text` | The PostgreSQL WAL file name of a position, as backup tools expect it. |

Arguments can be passed by position or by name:

<SqlLogicTest id="operate/backup/named" />

<SqlLogicTest id="operate/backup/stop_named" hideResult />

## During a backup

Queries, writes, checkpoints, compactions and drops run as usual. A `pg_backup_start` issued while a checkpoint runs waits for it, and a [`CHECKPOINT`](../reference/sql/statements/checkpoint.md) issued while `pg_backup_start` records its position waits for that.

The segment files the backup's snapshot uses stay until `pg_backup_stop`: the files a compaction replaces and the files of dropped tables, indexes and databases are removed then, instead of at once. Plan disk space for the length of the backup.

## A server directory on an object store

When the server directory is on S3 or another object store, `pg_backup_start` copies its snapshot inside the store, without downloading it. Between `pg_backup_start` and `pg_backup_stop`, copy every object under the server directory's prefix to a new prefix with any S3 tool, then store the `labelfile` text as the object `backup_label` under the new prefix. A server started on the new prefix, with its own WAL directory, restores the backup as in [Restoring](#restoring).

## Monitoring

`pg_stat_progress_basebackup` shows a `pg_backup_start` that is running:

<SqlLogicTest id="operate/backup/progress" />

`phase` is one of:

| Phase | Meaning |
|---|---|
| `initializing` | Starting. |
| `waiting for checkpoint to finish` | A checkpoint is running; the backup starts when it finishes. |
| `waiting for in-flight commits` | Transactions that are committing are finishing; the backup position is recorded next. |

`backup_total`, `backup_streamed`, `tablespaces_total` and `tablespaces_streamed` are always 0. Once `pg_backup_start` has returned, the view no longer shows the backup.

## Subscriptions after a restore

A restored server starts with every [subscription](../reference/sql/statements/create-subscription.md) disabled, and logs a warning for each one. Their publishers' replication slots have moved past the restored position, so resuming as they are would skip the transactions in between, and the server the backup was taken from may still be using those slots. To resume a subscription, either check that its slot on the publisher can still provide what the restored server needs, or create a new slot and resynchronize, then run `ALTER SUBSCRIPTION ... ENABLE`. The subscription stays disabled across restarts until you do.

## Volume snapshots

When the server directory lives on storage that takes crash-consistent snapshots, a snapshot of the running server's volume is a backup. A crash-consistent snapshot holds every write the volume had completed at that moment, the same state the volume would be in after a power failure, and SereneDB recovers from it at startup the way it recovers from a crash. No `backup_label` is needed: start the server on a volume restored from the snapshot.

The major clouds take such snapshots of their block storage:

- AWS: EBS snapshots, and multi-volume snapshots of all the volumes of an instance.
- Google Cloud: persistent disk snapshots, and machine images for the disks of a VM.
- Azure: managed disk snapshots, and crash-consistent VM restore points for the disks of a VM.

Storage arrays and filesystems with point-in-time snapshots (LVM, ZFS, btrfs) work the same way.

Keep the whole server directory, with its WAL directory, on one volume. If they span several, snapshot all of them in one crash-consistent operation, such as the provider's multi-volume snapshot; snapshots of the volumes taken one after another do not form a consistent backup.

A snapshot taken between `pg_backup_start` and `pg_backup_stop` can also be restored to the moment `pg_backup_start` returned, by writing the `labelfile` from `pg_backup_stop` as `backup_label` before starting the server, as in [Restoring](#restoring).

## `pg_dump`

[`pg_dump`](https://www.postgresql.org/docs/current/app-pgdump.html) of PostgreSQL 18 or newer writes one database of a running server as SQL statements: its schemas, types, tables with their rows, indexes, views, functions, sequences, comments and privileges, as they were when it started. The statements create the same objects in another SereneDB database:

```bash
pg_dump -h 127.0.0.1 -p 7890 -U postgres shop > shop.sql
createdb -h 127.0.0.1 -p 7890 -U postgres shop_copy
psql -h 127.0.0.1 -p 7890 -U postgres -d shop_copy -f shop.sql
```

- `pg_dumpall --globals-only` writes the roles, which belong to no database.
- The dump holds `CREATE FOREIGN DATA WRAPPER` and `ALTER FOREIGN DATA WRAPPER` statements for the built-in wrappers. SereneDB doesn't have these statements: they fail during the restore, and nothing is missing. `pg_dump --schema=...` leaves them out.
- `pg_dump` knows the types and objects of PostgreSQL only. A column of a type that PostgreSQL doesn't have, such as `STRUCT`, `MAP`, `UNION`, `HUGEINT` or a list of lists, is written with the closest type of PostgreSQL, and a macro as an incomplete function. [Jobs](../reference/sql/statements/create-job.md), [subscriptions](../reference/sql/statements/create-subscription.md) and secrets are left out. [`EXPORT DATABASE`](../reference/sql/statements/export-import-database.md) writes a database with everything that SereneDB adds.

## pgBackRest

[pgBackRest](https://pgbackrest.org) takes full backups of SereneDB and restores them. It runs on the server's host, reads the server directory directly, and connects over TCP. A minimal configuration:

```ini
[global]
repo1-path=/var/lib/pgbackrest

[serenedb]
pg1-path=/var/lib/serenedb/data
pg1-port=7890
pg1-socket-path=127.0.0.1
pg1-user=postgres
```

- `pg1-path` is the server directory.
- `pg1-port` and `pg1-socket-path` are the port and address the server listens on. By default SereneDB listens on `127.0.0.1:7890` only. An IP address in `pg1-socket-path` makes pgBackRest connect over TCP instead of a Unix socket.

Create the stanza once, then back up and restore:

```bash
pgbackrest --stanza=serenedb stanza-create
pgbackrest --stanza=serenedb --type=full --no-archive-check backup
pgbackrest --stanza=serenedb --type=none restore
```

- `backup` needs `--no-archive-check`: SereneDB has no WAL archiving.
- `restore` needs `--type=none`, and restores into an empty server directory. Start the server on it afterwards; pgBackRest has already written `backup_label`.

Limitations:

- Only full backups (`--type=full`) are supported.
- `pgbackrest check` cannot pass, because it waits for archived WAL.
- Restoring single databases (`--db-include`) and point-in-time recovery are not supported.
