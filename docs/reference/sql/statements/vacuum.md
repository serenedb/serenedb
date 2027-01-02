---
redirect_from:
    - /docs/sql/statements/vacuum
title: "VACUUM: flush writes and reclaim space"
sidebar_label: VACUUM
description: "Use VACUUM options to flush recent writes or compact tables and inverted indexes to reclaim space. Plain VACUUM is accepted for PostgreSQL compatibility."
split: headings
sidebar_position: 45
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './vacuum.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

`VACUUM` serves two roles in SereneDB. Without options it is a PostgreSQL-compatible no-op on SereneDB tables, accepted so that existing tooling keeps working. It is also extended with options that maintain tables and their [inverted indexes](./create-index.md).

## Standard `VACUUM` and `ANALYZE`

On a SereneDB table, `VACUUM` and `ANALYZE` without the options below do no work — they are accepted purely for PostgreSQL compatibility.

The bare form:

<SqlLogicTest id="reference/sql/statements/vacuum/example_001" />

[`ANALYZE`](./analyze.md) is accepted as well:

<SqlLogicTest id="reference/sql/statements/vacuum/example_002" />

Targeting specific tables, each optionally with a column list, is also accepted and is likewise a no-op:

<SqlLogicTest id="reference/sql/statements/vacuum/example_003" />

<SqlLogicTest id="reference/sql/statements/vacuum/example_004" />

So are PostgreSQL's options that choose how the work is done, as its tool `vacuumdb` sends them: `FREEZE`, `VERBOSE`, `DISABLE_PAGE_SKIPPING`, `SKIP_DATABASE_STATS`, `ONLY_DATABASE_STATS`, `SKIP_LOCKED`, `PARALLEL`, `INDEX_CLEANUP`, `TRUNCATE`, `PROCESS_MAIN`, `PROCESS_TOAST` and `BUFFER_USAGE_LIMIT`. `ANALYZE` takes `VERBOSE`, `SKIP_LOCKED` and `BUFFER_USAGE_LIMIT`. They change nothing, and `VERBOSE` prints nothing.

`VACUUM FULL` is not supported:

<SqlLogicTest id="reference/sql/statements/vacuum/example_005" />

`VACUUM` and `ANALYZE` of a table need the `MAINTAIN` privilege on it, or ownership of it or of its database. For a table the role may not maintain, they emit the warning `permission denied to vacuum "<table>", skipping it` (or `analyze`) and change nothing. For a view or an index the warning is `skipping "<name>" --- cannot vacuum non-tables or special system tables`.

`VACUUM`, with or without the options below, cannot run inside a transaction block. `ANALYZE` can.

## Table and Index Maintenance

SereneDB extends `VACUUM` with options that maintain tables and their [inverted indexes](./create-index.md). A statement takes **at most one** of these options, and an extension option cannot be combined with `ANALYZE`. Except for the `_ALL` options, it takes one or more names, separated by commas. The options fall into three families.

Once one of these statements returns, every statement whose snapshot is taken afterwards, in any session, sees the storage it left: the segments a flush wrote, the merged segments of a compaction and the `rowid` values that come with them.

### Flushing — `FLUSH_*`

A committed `INSERT`, `UPDATE` or `DELETE` is visible to every snapshot taken after its commit, full-text search included, whether or not it was flushed. A table holds its most recent writes in memory and writes them to its on-disk segments later. `FLUSH_*` writes them now; `FLUSH_INDEX` flushes the table the index belongs to, and does nothing for an index on a view. It does not change query results:

<SqlLogicTest id="reference/sql/statements/vacuum/example_007" />

### Compacting — `COMPACT_*`

`COMPACT_*` merges the segments of tables and of inverted indexes on views to reclaim space and keep queries fast; `COMPACT_INDEX` compacts the table an index belongs to, or the index itself when it is on a view. It does not change query results:

<SqlLogicTest id="reference/sql/statements/vacuum/example_008" />

Tables and inverted indexes on views also compact in the background by default (see [Background compaction](../../../search/visibility-and-maintenance.md#background-compaction)); `COMPACT_*` merges on demand, including when background compaction is disabled. A table is merged into a single segment, or into several when it has more than 2,147,483,646 rows, the most a segment holds; a table with a [sort key](./create-table.md#sort-keys) and more than 1024 segments is merged in rounds. Set `sdb_compact_target_segments` to `N` to stop at `N` segments instead: the segments are split into `N` disjoint groups and each group is merged into one segment, so no single merge holds the whole table. In a table with a sort key, the groups are of about the same size and hold neighbours in the key, so a filter on it still skips most segments. Up to `threads` groups merge at once, so a larger `N` finishes sooner and holds more merges in memory at a time. Each merge uses at most `threads` CPU cores and shares them with the session's other work; cancelling the statement or reaching `statement_timeout` stops the merges in progress, and the groups merged before that keep their merged segments.

<SqlLogicTest id="reference/sql/statements/vacuum/example_011" />

### Packing in-memory tables — `PACK_TABLE`

A [temporary table](./create-table.md#temporary-tables) and its inverted indexes are kept in memory. Each segment the table writes out of its newest rows or merges is packed, each of its files into one allocation, so that queries read it as fast as a segment on a local disk. A segment written when the memory limit left no room to pack it is kept as it was written: queries on it are slower, and under memory pressure its memory is written to the temporary directory. `VACUUM (PACK_TABLE) table` packs every such segment of the table:

<SqlLogicTest id="reference/sql/statements/vacuum/example_012" />

The option takes a table name and applies only to temporary tables:

```text
ERROR:  "articles" is not an in-memory table
DETAIL:  VACUUM (PACK_TABLE) applies to temporary tables.
```

### Scopes

Each option applies at the scope named by its suffix and takes the matching object name as its argument:

| Scope | `FLUSH` | `COMPACT` | Argument |
|---|---|---|---|
| Index | `FLUSH_INDEX` | `COMPACT_INDEX` | index name |
| Table | `FLUSH_TABLE` | `COMPACT_TABLE` | table name |
| Schema | `FLUSH_SCHEMA` | `COMPACT_SCHEMA` | `[database.]schema` |
| Database | `FLUSH_DATABASE` | `COMPACT_DATABASE` | database name |
| Everything | `FLUSH_ALL` | `COMPACT_ALL` | *(none)* |

Object names may be qualified, for example `VACUUM (FLUSH_TABLE) mydb.public.articles`. The `*_ALL` scopes take no argument and cover every database of the server but not attached databases.

The statistics of a table and its indexes follow its segments as they are written and compacted, so there is no option to recompute them.

A table you may not maintain is skipped with a warning such as `permission denied to compact "articles", skipping it`; an index is maintained under the privileges of its table or view. A read-only database, such as one attached with `READ_ONLY`, refuses the options that name an object.

### Combining options

A statement accepts at most one maintenance option, and a maintenance option cannot be combined with `ANALYZE`:

<SqlLogicTest id="reference/sql/statements/vacuum/example_010" />

## Reclaiming Space

`VACUUM` without options does not reclaim space. `COMPACT_*` rewrites a table's segments without the rows deleted from it.

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

See the [scope table](#scopes) for the valid `( … )` maintenance options and their arguments.
