---
title: CHECKPOINT
draft: true
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CHECKPOINT` statement writes a snapshot of the catalog and of every table, including the rows, deletes and updates tables still hold in memory, then removes the write-ahead log (WAL) files the snapshot covers, so that a restart replays less. It does not write rows to segments: [`VACUUM (FLUSH_*)`](../vacuum/index.md) does. It requires a superuser or a member of `pg_checkpoint`.

## Examples

Checkpoint the server's databases:

<SqlLogicTest id="sql/statements/checkpoint/index/example_001" />


`FORCE CHECKPOINT` is accepted as well:

<SqlLogicTest id="sql/statements/checkpoint/index/example_003" />


## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

The server writes a new snapshot on its own once the WAL written since the last one reaches [`max_wal_size`](../../../configuration/overview.md); see [Durability](../../indexes/inverted/maintenance.md#durability). This statement is for manual checkpoint actions.

## Behavior

The server's databases share one write-ahead log, so a checkpoint of any of them covers all of them. It runs while other transactions write, and `FORCE CHECKPOINT` behaves the same there.

Checkpoints run during a [backup](../../../operations/backup.md) too. A `pg_backup_start` issued while a checkpoint is running waits for it to finish, and a checkpoint issued while `pg_backup_start` records its position waits for that.

Also see the related [`PRAGMA` option](../../../configuration/pragmas.md#force-checkpoint) for further behavior modification.

### Reclaiming Space

In the server's databases, a checkpoint does not drop deleted rows: compaction does, in the background or with [`VACUUM (COMPACT_*)`](../vacuum/index.md).
