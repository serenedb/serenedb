---
redirect_from:
    - /docs/sql/statements/checkpoint
title: "CHECKPOINT: write a snapshot to disk"
sidebar_label: CHECKPOINT
description: "Write a snapshot of the catalog and the tables with CHECKPOINT, so a restart replays less of the write-ahead log."
split: headings
sidebar_position: 7
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './checkpoint.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CHECKPOINT` statement writes a snapshot of the catalog and of every table, including the rows, deletes and updates tables still hold in memory, then removes the write-ahead log (WAL) files the snapshot covers, so that a restart replays less, and the files of replaced segments and dropped tables that only the previous snapshot used. It does not write rows to segments: [`VACUUM (FLUSH_*)`](../../../reference/sql/statements/vacuum.md) does. It requires a superuser or a member of `pg_checkpoint`.

## Examples

Checkpoint the server's databases:

<SqlLogicTest id="reference/sql/statements/checkpoint/example_001" />


`FORCE CHECKPOINT` is accepted as well:

<SqlLogicTest id="reference/sql/statements/checkpoint/example_003" />


## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

The server writes a new snapshot on its own once the WAL, the segment files commits wrote since the last one and the replaced and dropped files kept for it together reach [`max_wal_size`](../../../reference/settings.md), and sooner when it is idle; see [Durability](../../../search/visibility-and-maintenance.md#durability). This statement is for manual checkpoint actions.

## Behavior

The server's databases share one write-ahead log, so a checkpoint of any of them covers all of them. It runs while other transactions write, and `FORCE CHECKPOINT` behaves the same there.

Checkpoints run during a [backup](../../../operate/backup.md) too. A `pg_backup_start` issued while a checkpoint is running waits for it to finish, and a checkpoint issued while `pg_backup_start` records its position waits for that.

### Reclaiming Space

In the server's databases, a checkpoint does not drop deleted rows: compaction does, in the background or with [`VACUUM (COMPACT_*)`](../../../reference/sql/statements/vacuum.md).

The files of replaced segments and of dropped tables, indexes and databases stay on disk while the last snapshot uses them. `CHECKPOINT` after a compaction or a `DROP` removes them before it returns. It waits for no query, transaction or backup: the files one of them still uses are removed in the background once nothing uses them. After a snapshot the server writes on its own, it removes the files in the background.

A file that can't be removed, for example because an object store does not answer, does not fail the statement: the server logs a warning and tries again with the next `CHECKPOINT` or the next snapshot it writes on its own.
