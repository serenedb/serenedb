---
redirect_from:
    - /docs/sql/indexes/inverted/maintenance
title: Maintenance & Introspection
description: "Tune background compaction and write memory for tables and inverted indexes, run VACUUM by hand, and inspect indexes with sdb_indexes() and sdb_metrics."
sidebar_position: 17
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

A search reads the snapshot of its transaction like any other read, full-text matches with `@@`, scores and vector search included: it finds the rows committed before that snapshot was taken and the transaction's own writes. An inverted index over a view makes its rows searchable when `CREATE INDEX` or a [`REINDEX`](./views.md#refreshing-the-index) pass finishes. Segments are *compacted* in the background to keep queries fast. This page covers that lifecycle and how to inspect an index.

```mermaid
flowchart LR
    w["INSERT / UPDATE / DELETE"] -->|commit| idx["visible to later snapshots, @@ included"]
    idx -->|compaction| merged["fewer, larger segments"]
```

## Visibility

A committed row is found by every snapshot taken after its commit, through the table and through each inverted index on it; a `REPEATABLE READ` transaction that took its snapshot earlier does not see it (see [Isolation Level](../reference/sql/statements/transactions.md#isolation-level)). A transaction indexes its rows when it commits, so a search right after writes costs the same as any other search.

<SqlLogicTest id="search/visibility-and-maintenance/example_001" />

## Background intervals

`compaction_interval` controls the background compaction of a table (set at `CREATE TABLE ... WITH`) and of an inverted index on a view (set at `CREATE INDEX ... WITH`); `0` disables it. See [Background compaction](#background-compaction).

View-backed indexes have a second interval, `reindex_interval`, which re-scans the view's *source* for new, changed and removed data -- see [Refreshing the index](./views.md#refreshing-the-index).

An inverted index on a table has no storage or background tasks of its own: the table's options run compaction for every index on it. Set them on the table, in `CREATE TABLE ... WITH` or with [`ALTER TABLE ... SET`](../reference/sql/statements/alter-table.md#set--reset-table-options), whether or not it has indexes. `CREATE INDEX ... WITH` and `ALTER INDEX ... SET` reject them for an index on a table. They also reject the options that only `CREATE TABLE ... WITH` sets on a table: `row_group_size`, `block_size`, [`segment_memory_max`](#write-memory) and `optimize_top_k`. `segment_docs_max` doesn't apply to such an index and is rejected too.

<SqlLogicTest id="search/visibility-and-maintenance/example_007" />

## Background compaction

Compaction is on by default, for tables and inverted indexes on views alike: every `compaction_interval` milliseconds a background task merges segments of similar size into larger ones, so a table loaded in many small batches does not keep one segment per batch. A table runs one background merge at a time, chosen among all of its segments: segments written while a merge runs wait for it to end and then merge with its result, so a stream of small writes is not merged again and again in small groups. Different tables merge at the same time. Three more `WITH` options shape each merge:

| Option | Default | Controls |
|---|---|---|
| `compaction_max_segments` | `10` | Segments merged by one background compaction |
| `compaction_max_segments_bytes` | `5368709120` (5 GiB) | Size budget of one background compaction |
| `compaction_floor_segment_bytes` | `2097152` (2 MiB) | Segments smaller than this count as equal-sized when choosing what to merge |

The session settings of the same names hold the defaults a new table or index takes.

The same background task settles a table that stops receiving writes: once it finds nothing left to merge and no write arrived since, it writes the rows the table holds in memory to segments and merges them, so a table left alone ends up in a few large segments.

Background merges and every write of a table's in-memory rows to its segments, including the one `VACUUM (FLUSH_TABLE)` asks for, belong to no session: `statement_timeout` does not stop them, and while queries run they share the CPU with them as one more session would. Each of them, its vector index builds included, runs on at most [`compaction_threads`](../reference/settings.md#search-and-indexing) threads, half of `threads` by default; several tables merge at the same time. A `VACUUM` merge and its vector index builds run on the `threads` of its session.

Every merge, in the background or asked for with `VACUUM`, and every write of a table's in-memory rows to its segments shares [`memory_limit`](../reference/settings.md#memory-limit) with queries. A merge runs as many of its parts at once as fit in the memory the database grants it. With little memory merges take turns and at least one always makes progress.

A table deletes the files of the segments it no longer uses, whether or not compaction is enabled: those a merge, a rebuild or a write of in-memory rows replaced, and those a rolled-back transaction wrote. It does so as soon as no running query or statement reads them and the last [snapshot](#durability) does not use them. While a [backup](../operate/backup.md) runs, the files its snapshot uses stay until it ends.

While a table receives writes, compaction keeps the bytes it rewrites low: a merge never takes a segment larger than all the others it merges together, so small segments merge with each other until they reach the size of the large ones, and a segment is rewritten on its own to drop its deleted rows and fold its updates only once a fifth of its rows are deleted or updated. A steady stream of writes therefore does not keep rewriting large segments, however quickly its merges finish. Once writes stop, a segment is rewritten on its own as soon as any of its rows is deleted, so queries soon stop paying for deleted rows, or once a tenth of its rows are deleted or updated; merges keep the same rule, so pauses between writes do not keep merging large segments with small ones. A table left without writes for longer merges its remaining segments without these limits and folds their updates: checks that find nothing to merge come less and less often, from twice `compaction_interval` up to `compaction_interval` plus 30 seconds, and the sixth such check in a row lifts the limits, about 36 seconds after the last write at the default interval. Background compaction never takes a segment larger than half of `compaction_max_segments_bytes`, or a quarter of it on a server with fewer than 12 `threads`, unless a larger share of its rows is deleted than in the whole table: such a segment is not rewritten to fold its updates or merged with newer segments.

A merge has to be worth the bytes it rewrites: one that would rewrite more than that same share of `compaction_max_segments_bytes`, half or a quarter, for each segment it removes is not run. Under the default 5 GB budget on a server with 12 or more `threads`, two segments of 2.4 GB therefore stay as they are, while three segments of 1.6 GB or ten segments of 350 MB merge into one.

`SET GLOBAL compaction_threads = N` sets the threads of each background merge, at most 1024, and `0` returns to half of `threads`: raise it to finish compaction sooner after a bulk load, lower it to leave more of the machine to queries. A merge that finishes starts the next one while there is something to merge.

- **Disable** background compaction with `compaction_interval = 0`, in `WITH` at creation or later with [`ALTER TABLE ... SET`](../reference/sql/statements/alter-table.md#set--reset-table-options) for a table and `ALTER INDEX ... SET` for an index on a view. Segments are then merged only when you ask for it, the table is not settled in the background, and the rows it holds in memory reach its segments when they grow to [`segment_memory_max`](#write-memory), at a checkpoint or with `VACUUM (FLUSH_TABLE)`.
- **Enable** it again, or change how often it runs, the same way with a non-zero interval. `RESET (compaction_interval)` returns to the session default. The change applies to the running background task at once.
- **Compact manually** at any time, whether background compaction is enabled or not, with `VACUUM (COMPACT_INDEX)` or `VACUUM (COMPACT_TABLE)` -- see [below](#manual-maintenance-with-vacuum).

<SqlLogicTest id="search/visibility-and-maintenance/example_006" />

## Manual maintenance with `VACUUM`

Each operation comes in a family scoped to a single index, a table, a schema, a database, or instance-wide (`*_ALL`, which takes no argument). At most one maintenance option may appear per `VACUUM` statement.

| Operation | Forms | Effect |
|---|---|---|
| Flush | `FLUSH_INDEX` · `FLUSH_TABLE` · `FLUSH_SCHEMA` · `FLUSH_DATABASE` · `FLUSH_ALL` | Write the rows a table holds in memory to its on-disk segments |
| Compact | `COMPACT_INDEX` · `COMPACT_TABLE` · `COMPACT_SCHEMA` · `COMPACT_DATABASE` · `COMPACT_ALL` | Merge segments to reclaim space and speed queries |

<SqlLogicTest id="search/visibility-and-maintenance/example_002" />

The [relevance scores](./relevance.md) and planner statistics of a table and its indexes follow the rows as they are written and compacted, so they never need recomputing.

## Refreshing view-backed indexes

A [view- or external-data-backed index](./views.md) holds a snapshot of its source and does not track later changes on its own. `REINDEX INDEX <name>` refreshes it in one pass, incrementally for Iceberg tables and file globs, and the `reindex_interval` index option repeats that pass in the background. See [Refreshing the index](./views.md#refreshing-the-index).

## Schema changes on an indexed table

An inverted index follows the changes of its table. It reads the columns it lists and those that an [indexed expression](./what-to-index.md#indexing-expressions) of it uses: `(s['id']::INTEGER)` reads the column `s`.

- **`RENAME` column, table or index** -- the index follows the rename.
- **`ADD COLUMN`** -- the index is unaffected.
- **`ALTER COLUMN ... TYPE`** on a column that the index reads -- the index is rebuilt over the converted values in the same statement. The statement fails when the index cannot be made over the new type, such as a text search dictionary on a column that becomes an `INTEGER`.
- **`ADD` / `DROP` / `RENAME` of a struct field** in a column that the index reads -- the index is rebuilt too. The statement fails when an indexed expression uses the field that is dropped or renamed: drop the index first, then create it again over the changed column.
- **`DROP COLUMN`** on a column that the index reads -- drops the index.
- **`DROP COLUMN`** on any other column -- the index is unaffected.

See [Rewrites and concurrent changes](../reference/sql/statements/alter-table.md#rewrites-and-concurrent-changes) in the `ALTER TABLE` reference for how these statements treat concurrent writers.

## Performance

Tuning is mostly about the background cadence and segment layout; use only the options that exist:

- **Compaction cadence** -- `compaction_interval` governs how aggressively segments merge; the files of the segments a merge replaces are deleted once nothing reads them and the last [snapshot](#durability) does not use them.
- **Row-group size** -- `row_group_size` sets how many rows the columnstore of a table, or of an index on a view, groups together, for norm columns too; norms share this one setting. A row group holds at most that many rows: compaction keeps the row groups of a segment that holds a full one, so a merged segment can hold shorter ones where its sources ended. It must be a multiple of the vector size (2048), and it is also the unit a scan hands to one worker: a table whose segments hold few row groups cannot spread a scan over more threads than it has row groups, so lower it when rows are expensive to materialise and the table is small. It is fixed when the table, or the index on a view, is created.
- **Block size** -- `block_size` sets how finely a table's text columns are cut into [segments](../data/compression.md#segments-and-row-groups): a smaller value reads less around a single row and compresses a little worse. It is a power of two from 16384 to 262144 (the default), is fixed at `CREATE TABLE`, and its default comes from the database's `BLOCK_SIZE` and then the `default_block_size` setting.
- **Index and load order** -- create the index after a load of single-row `INSERT ... ON CONFLICT` statements in one transaction: each of them took 3 to 5 times as long with the index in place. For other loads, creating the index first was as fast or faster: one `INSERT ... SELECT` of 100,000 vectors took 4.2 seconds with an `hnsw` index in place and 4.4 seconds with the index created afterwards, and the index came out the same size.
- **Whole-relation aggregates** -- `count(*)` over a table or an index relation (`FROM my_index`) without a `WHERE` clause is answered from the document counts, without reading any document. `count(column)`, `min` and `max` of numeric and temporal `INCLUDE`d columns and of keyword columns, `sum` and `avg` of integer and `DECIMAL` ones, and `sum` and `avg` of the `octet_length` of a text or `BLOB` column are answered the same way, as are those of its `length` if every text in it is ASCII. They read the documents while the relation holds deleted or updated ones, which compaction removes, and when the query has any other aggregate beside them. `EXPLAIN` shows no index scan for an aggregate answered this way.
- **Top-K** -- set [`optimize_top_k`](./relevance.md#top-k-queries-and-wand-pruning) to accelerate `ORDER BY <scorer> ... LIMIT k`.
- **Write memory** -- [`segment_memory_max`](#write-memory) sets the segment size a write produces and what the write holds in memory.

## Write memory {#write-memory}

A table holds its committed rows in memory, indexed and searchable, together with the deletes and in-place updates of the rows on its segments, until they reach `segment_memory_max`, set in the table's `CREATE TABLE ... WITH (segment_memory_max = ...)` clause and defaulting to 256 MiB. It then frees memory in the background: it writes its rows to disk as one segment when they take most of it, and otherwise rewrites the segment holding the most deletes and updates, without its deleted rows. A write also holds up to `compaction_floor_segment_bytes` of its own rows, 2 MiB by default, before it indexes them: below that size a segment of their own would be one compaction merges right away; a write with more rows writes them to disk as segments of its own. A write that commits while its table already holds `segment_memory_max` in memory, because the background write is still running, writes its rows to disk as a segment of its own too, so the memory a table holds stays near its limit. `segment_memory_max` is below 4 GiB. Estimate the peak for one writing transaction as:

| Write | Peak memory |
| :--- | :--- |
| Serial `INSERT` / `UPDATE` | ≈ `segment_memory_max` + `compaction_floor_segment_bytes` |
| Parallel `INSERT` / `UPDATE` | ≈ `segment_memory_max` x threads |

Lower `segment_memory_max` to cap that peak, raise it for larger segments and less compaction work.

A table with a [sort key](../reference/sql/statements/create-table.md#sort-keys) counts the memory its sorting needs within `segment_memory_max`: a large write to it produces smaller segments than the same write to a table without one, and it writes its rows from memory to disk sooner. The difference is largest for tables with few, narrow columns. Writing those rows to disk in key order holds, on top of that limit, one column of those rows or one indexed term's occurrences for each part of the write that runs at once; it runs only as many parts at once as fit in the memory it shares with queries ([Background compaction](#background-compaction)), and always at least one.

```sql
CREATE TABLE docs (id BIGINT, body TEXT)
  WITH (segment_memory_max = 134217728);  -- 128 MiB
```

<DocCallout type="tip">

`DELETE` sits outside this bound, but costs little: until the removal is applied, a removed row takes at most a few bytes and a run of consecutive rows almost none, so even a million-row `DELETE` stays within a few megabytes.

</DocCallout>

## Durability {#durability}

A commit is durable once the server's write-ahead log (WAL) holds it; one WAL serves every database. The server writes a new snapshot of the catalog and of every table, with the rows, deletes and updates they hold in memory, once the WAL, the segment files commits wrote since the last snapshot, and the replaced and dropped files kept because that snapshot uses them together reach [`max_wal_size`](../reference/settings.md) (1 GB by default), or the size of the last snapshot if that is larger. Each row counts once: writing rows from memory to segments and building an index add nothing, and a merged file counts only what the files it replaced counted. Files deleted before a snapshot uses them stop counting. After a restart, every segment file the last snapshot doesn't use counts in full. One large write can pass the limit until its snapshot is written. The server then removes the WAL files the snapshot covers, while writes go on. [`CHECKPOINT`](../reference/sql/statements/checkpoint.md) takes a snapshot at once. After a crash, the server reads the snapshot and replays the WAL written after it. It also lists every table's directory and removes the files that neither the snapshot nor a committed transaction refers to, such as those of writes the crash cut short; after a clean shutdown it starts without listing them.

The segment files the last snapshot uses stay on disk until the next one is written, also when a merge has replaced them or their table or index was dropped, so the snapshot can be read even when [its WAL is lost](../operate/upgrades.md#on-an-object-store). A merge or a `DROP` therefore frees their disk space with the next snapshot: the server removes the files in the background after a snapshot it writes on its own, and [`CHECKPOINT`](../reference/sql/statements/checkpoint.md#reclaiming-space) removes them before it returns. When a snapshot cannot be written, the server logs a warning and keeps both the WAL and those files until one succeeds. It tries again on its own once they have grown by the same limit since the failure; `CHECKPOINT` tries at once.

A server left idle settles on its own: once nothing commits, every table has written the rows it held in memory to segments and [background compaction](#background-compaction) finds nothing left to merge, the server writes a snapshot if the WAL and the files counted with it are at least as large as the last snapshot, so they stay small and a restart replays little. It doesn't wait for tables with `compaction_interval = 0`.

A query sees every row its snapshot sees, including the rows a table still holds in memory, and reads them there, searches included: a query never writes. After a crash, the server replays those rows from the WAL.

## Session settings {#session-settings}

Beyond the per-index `WITH` options, a few **`sdb_`-prefixed session settings** tune search at query time. Set them per connection with `SET` (and restore with `RESET`); they affect only the current session:

| Setting | Default | Effect |
| :--- | :--- | :--- |
| `sdb_disable_top_k_optimization` | `false` | When `true`, the optimizer does **not** pull `ORDER BY <scorer> DESC LIMIT k` into the index scan, so [WAND top-K pruning](./relevance.md#top-k-queries-and-wand-pruning) never engages. Useful to A/B the optimization or work around a plan regression. |
| `sdb_levenshtein_max_terms` | `50` | Maximum number of dictionary terms a fuzzy predicate ([`ts_levenshtein`](../reference/sql/functions/search/full-text.md#ts_levenshtein)) expands to, per index segment. The terms closest to the query survive; the rest neither match nor contribute to scoring. Raise it for wide expansions, or set `0` to match every term within the edit distance. A predicate on a column that a `ts_dict_*` query enumerates is exempt, since there the terms are the result; other predicates in the same query keep the cap. |
| `sdb_ivf_search_nprobe` | `-1` | Number of IVF cluster lists each segment scans per [vector](./vector-search.md) kNN query (`ORDER BY <dist> LIMIT k`). Higher = better recall, slower queries. `-1` lets the engine choose per segment, `1.3 · log10(max(LIMIT, 10)) · √lists` with `lists` the segment's rows over the index's posting size, so the lists scanned grow with the `LIMIT` and the segment size. On the [test data](./vector-tuning.md#ivf-nprobe) it kept recall between 0.91 and 0.96 at a `LIMIT` of 10 and of 100. Does not affect range (`WHERE <dist> < r`) queries. |
| `sdb_ivf_max_search_fanout` | `-1` | Upper bound on the beam of the descent through a multi-level IVF centroid tree (large segments, or a small `sdb_ivf_posting_size`), where each level keeps the beam's worth of its nearest centroids and scores only their children. The beam follows `sdb_ivf_search_nprobe` as the query resolves it; a narrower one scores fewer centroids at some recall cost. Applied after `sdb_ivf_min_search_fanout`, so setting both to one value fixes the beam. `-1` leaves it unbounded. Does not affect range queries. |
| `sdb_ivf_min_search_fanout` | `-1` | Lower bound on the same beam. A wider one reaches clusters a narrow descent misses, and one as wide as the segment's list count makes the descent exact. `-1` leaves it unbounded. Does not affect range queries. |
| `sdb_hnsw_ef_search` | `-1` | Beam width of each segment's search for an [HNSW](./vector-search.md#hnsw) kNN query. Higher = better recall, slower queries. A value is used as written, floored only at the share of the query's `LIMIT` one segment is expected to hold. `-1` lets the engine choose: the index's `ef_construction` or the `LIMIT`, whichever is larger, which keeps recall high at any `LIMIT` without tuning. |
| `sdb_hnsw_filter_mode` | `auto` | How an [HNSW](./vector-search.md#filtered-search) index answers a kNN query with a `WHERE`: `auto` picks by the predicate's estimated selectivity and, where codes are long or the rows near the query are mostly rejected, walks as `twohop`, `scan` scores every admitted row, and `walk`, `prune`, `twohop` and `bridge` force a walk shape. For measurement -- `auto` is the one to leave alone. |
| `sdb_hnsw_column_filter` | `auto` | How an [HNSW](./vector-search.md#filtered-search) walk answers a predicate the columnstore can evaluate: `fold` evaluates one on columns the index does not index (`INCLUDE`d ones) over the whole segment before the walk, and answers one on indexed columns from the index; `read` reads the columns of each row the walk reaches, for indexed columns of a table too; `auto` reads while the walk is expected to reach few enough rows for that to cost less than the fold, or than the index for an indexed column, pricing a read by the columns' encodings. For measurement -- `auto` is the one to leave alone. |
| `sdb_ann_rescore_width` | `-1` | For a quantized (`quant` other than `none`) [vector](./vector-search.md#rescoring) index, how far a candidate's code score may be off and still have it re-read at full precision: candidates from every segment are re-scored while their code score plus this many times the code's estimated error could still beat the `k`-th best exact score. `0` answers from the codes alone; `-1` uses a width per quantizer, listed under [Re-scoring](./vector-search.md#rescoring). Ignored for unquantized indexes. |
| `sdb_maxsim_overfetch` | `10` | For a [multi-vector](./vector-search.md#maxsim) `maxsim()` search, how many index entries each query vector keeps, as a multiple of the `LIMIT`. A row none of the kept entries belongs to is not a candidate, so a larger value finds more of the true top at a higher cost. Must be positive. |
| `sdb_ann_force_exact` | `false` | Skip the ANN walk and return the exact answer, for a nearest-`k` query and a distance range alike. Every row with a vector is considered; an `hnsw` index's 8-bit codes (`sq8`, `usq8`) rule out most rows before their stored vectors are read. Useful to measure recall. `false` leaves the choice to the engine, which may still answer a selective filter with an exact scan. |
| `sdb_compact_target_segments` | `1` | How many segments `VACUUM (COMPACT_*)` leaves in a table. `0` or `1` merges every segment into one; a larger `N` splits the segments into `N` disjoint groups and merges each into one segment, so no single merge holds the whole table. Up to `threads` groups merge at once, which finishes sooner and holds that many merges in memory. A table with `N` segments or fewer is left as it is. |

```sql
SET sdb_ivf_search_nprobe = 32;  -- scan more IVF clusters for this session
SET sdb_hnsw_ef_search = 256;    -- widen the HNSW beam
SET sdb_ann_rescore_width = 3;   -- re-score more candidates of a quantized index
SET sdb_levenshtein_max_terms = 256; -- widen fuzzy expansion
-- ... run queries ...
RESET sdb_ivf_search_nprobe;     -- back to the default
```

## Introspection

List the inverted indexes with the `sdb_indexes()` table function:

<SqlLogicTest id="search/visibility-and-maintenance/example_004" />

The standard `pg_indexes` view also lists them (alongside the primary-key index), with the `CREATE INDEX` statement in its `indexdef` column:

<SqlLogicTest id="search/visibility-and-maintenance/example_005" />

<DocCallout type="info">

An inverted index on a table has no storage of its own, so `pg_relation_size()` and `pg_indexes_size()` count it as `0`; its data is part of `pg_relation_size()` of the table. `pg_relation_size()` of an inverted index on a view returns its size on disk, and `pg_indexes_size()` of a view returns `0`.

</DocCallout>

### Statistics in `sdb_metrics` {#sdb-metrics}

The `sdb_metrics` system table exposes live runtime metrics. Most rows are process-wide gauges (connection counts, active/pending maintenance tasks, the [cache and uploads of index files on an object store](../operate/storage.md#caching)) and carry a `NULL` `relation_id`. In addition, **each table and each inverted index on a view contributes a row per statistic**, tagged with its oid in the `relation_id` column -- describing its physical state and the health of its background maintenance. An inverted index on a table has no storage of its own and contributes no rows: the table's rows cover its indexes.

| Column | Description |
| :--- | :--- |
| `metric` | Metric name |
| `value` | Current value (`UBIGINT`) |
| `description` | Human-readable description |
| `relation_id` | Oid of the table or inverted index the row describes (a relation in `pg_class`), or `NULL` for a process-wide gauge |

The metrics of each table and inverted index:

| Metric | Meaning |
| :--- | :--- |
| `num_docs` | Documents in committed segments, **including** deleted-but-not-yet-compacted |
| `num_live_docs` | Live (non-deleted) documents; `num_docs - num_live_docs` is the deleted backlog awaiting compaction |
| `num_buffered_docs` | Committed documents held in memory, not yet written to a segment |
| `num_segments` | Segments |
| `num_files` | Files of these segments |
| `index_size` | Size of these files, in bytes |
| `num_failed_cleanups` | Cleanup operations that failed |
| `num_failed_consolidations` | Consolidation (compaction) operations that failed |
| `avg_cleanup_time_ms` | Average duration of the last few cleanups, in ms |
| `avg_consolidation_time_ms` | Average duration of the last few consolidations, in ms |

The `avg_*` values are a rolling average over a small window of the most recent successful operations. Rows cover the tables and inverted indexes in the **current database**, the session's own [temporary tables](../reference/sql/statements/create-table.md#temporary-tables) included. Join `pg_class` to resolve the name. The segments of a temporary table are in memory: keep the relations with `relpersistence = 'p'` to compare `num_segments`, `num_files` or `index_size` with what is on disk. To group the rows by relation, join `pg_index` as well: an index's rows reach its view through `indrelid`, while a table's rows carry the table's own oid. Here `my_logs` is a table with the inverted index `logs_idx`, and the rows just inserted into `my_events` are still held in memory:

<SqlLogicTest id="search/visibility-and-maintenance/sdb_metrics" />

A growing `num_failed_*` or a climbing `avg_consolidation_time_ms` are signs that maintenance is falling behind the write rate -- see [Background intervals](#background-intervals) and [Performance](#performance) for the knobs.

## See also

- [Inverted Index](./index.md) · [Ranking](./relevance.md)
- [`VACUUM`](../reference/sql/statements/vacuum.md) -- full statement reference
- [`CREATE INDEX ... USING inverted`](../reference/sql/statements/create-index.md) -- index `WITH` options
