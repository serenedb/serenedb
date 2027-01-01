---
redirect_from:
    - /docs/sql/indexes/inverted/columnstore
title: Columnstore Storage & Compression
description: "Choose what a table's compression is for: default for tables that are written and queried all the time, compact for less disk space. Set it per table or per column, and check the result with pragma_storage_info."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Tables, and the `INCLUDE`d columns of an inverted index, store their columns compressed. The server chooses how to store every part of a column from the values in it. You choose what the compression is for, `default` or `compact`, for a table or for a single column. This page covers when to choose which, how to set it, what takes little space, and how to see what a table uses.

<a id="codecs"></a>
<a id="how-auto-chooses"></a>

## `default` or `compact`

| | `default` | `compact` |
| :--- | :--- | :--- |
| **Suits** | tables that are written and queried all the time | tables on an object store, tables that are written once and queried seldom, such as archives and audit logs, and large columns that queries seldom read |
| **Disk space** | little | less for most data |
| **CPU time of inserts and compaction** | little | more |
| **CPU time of queries** | little | more |
| **Time to read what is not in memory** | little | less, the slower the storage the more so |

Both store the same values, down to the last digit of a `DOUBLE`, and every query works on both. How much space `compact` saves depends on the data, so [compare the two](#inspecting-storage) on a sample of your own rows.

<a id="choosing-a-codec"></a>

## Setting the compression

### For a table

`compression` is a [table option](../reference/sql/statements/create-table.md#table-options):

<SqlLogicTest id="data/compression/table" />

A table created without the option takes the value of the `default_table_compression` setting, which is `default` unless you change it. An inverted index on a [view](../search/views.md) stores columns of its own: it takes the same `WITH (compression = ...)` in `CREATE INDEX`, and the same setting without it.

<SqlLogicTest id="data/compression/setting" />

### For a column

`USING COMPRESSION compact` stores one column compactly and leaves the others to the table, for example a long text that queries seldom return:

<SqlLogicTest id="data/compression/column" />

A column is stored compactly when the column or its table asks for it. `USING COMPRESSION DEFAULT`, the same as no clause at all, leaves the column to its table, so it doesn't exclude a column of a `compact` table. To keep some columns of a table `default`, leave the table `default` and name the others.

The choice for a list, map, struct, tuple, union, `JSON` or `VARIANT` column applies to everything inside it.

### How far `compact` goes

`compact` spends CPU time to store less, as long as reading less pays for it. On an object store, where every byte takes longer to arrive, it goes further than on a local disk. `ns_per_bit` says how far: the CPU time in nanoseconds that one saved bit may cost whenever it is read.

<SqlLogicTest id="data/compression/price" />

A good number is the CPU cores of the server divided by the Gbit/s that its storage delivers, such as `2` for 16 cores and 8 Gbit/s. A higher one stores less and takes more CPU time. `-1`, the default, takes `0.6` for a table on a local disk and `2` for one whose [tablespace](../reference/sql/statements/create-tablespace.md) is on an object store. The lowest is `0.2`, which is what `default` works with. `default` takes no options.

The option can be given wherever `compact` can: for a table, a column, the columns of an index and in `default_table_compression`.

`default` and `compact` are the only names, and any other fails:

<SqlLogicTest id="data/compression/names" />

### Changing it

<SqlLogicTest id="data/compression/change" />

`RESET (compression)` returns a table to the value of `default_table_compression`, and `SET COMPRESSION DEFAULT` returns a column to the choice of its table.

A change applies to the rows written afterwards. The rows a table already has stay as they are until a compaction stores their segment anew. [Background compaction](../search/visibility-and-maintenance.md#background-compaction) does that as it goes, for the segments it merges, and [`VACUUM (COMPACT_TABLE)`](../reference/sql/statements/vacuum.md) for all segments of a table at once, even if there is only one.

### For the columns of an index

An `INCLUDE`d column takes the same names through `included (compression = '...')`:

<SqlLogicTest id="data/compression/included" />

An index on a table stores no copy of its `INCLUDE`d columns: `compact` named there applies to the table's column, for the rows written while the index exists. When this changes the choice for the column, `CREATE INDEX` also writes the existing rows anew, which takes longer. Dropping the index hands the column back to its own declaration and its table's. `default` changes nothing, so it doesn't override a table or a column that asks for `compact`.

The columns of a [vector index](../search/vector-search.md) are compressed too. `compression = false` in the options of `hnsw` and `ivf` stores the vectors as plain arrays, whatever the table asks for, which searches faster and takes more disk space.

## What takes little space

A column takes much less space than its values when they

- are all equal, or all `NULL`,
- repeat, one after another or anywhere in the column,
- rise or fall steadily, as ids, sequences, and timestamps in the order of arrival do,
- lie in a narrow range, or have few digits after the decimal point, as prices and measurements in a `DOUBLE` column do,
- are texts with parts in common, such as URLs, log lines and JSON,
- are texts of one shape, such as UUIDs, trace ids and phone numbers, which take about as much as the numbers in them,
- equal those of another column of the table, which take next to nothing.

In a `compact` table, two more kinds of columns take little space: one that follows from another column with few distinct values, such as the name of a city beside its number, takes next to nothing, and one whose integers, decimals, dates or timestamps lie close to those of another column, such as the day of arrival beside the day of dispatch, takes only the space of the difference. A query that reads such a column reads the other one too.

Values without any of that, such as random 64-bit numbers, are stored as they are.

A list or map column whose values repeat, such as attribute maps shared by every record of the same resource, takes little more space than its distinct values, and expressions over it get cheaper the more its values repeat.

Rows with similar values next to each other compress best. A [sort key](../reference/sql/statements/create-table.md#sort-keys) keeps a table that way.

## What is cheap to read

A filter on an integer of up to 64 bits, a decimal of up to 18 digits, a date or a timestamp is cheap on a sorted or clustered column: rows that cannot match are skipped without being read.

Filters and expressions on a text column, and its `MIN` and `MAX`, get cheaper the more its values repeat.

Queries that need each value of a column only once, such as `SELECT DISTINCT country` or `count(DISTINCT country)`, take the different values of a row group where values repeat and don't look at its rows ([what counts as such a query](../analytics/performance/query-plans.md#explain-analyze)). On a local disk they then also leave out most of what tells which row has which value: nearly the whole column if it has few different values.

Queries that need only the sizes of a text column's values take less time than reading the values, the more so the longer the values are: `octet_length` and `strlen`, the character lengths (`length`, `char_length`, `character_length`, `len`) of ASCII-only values, comparisons with `''` and the length tests that mean the same (any of these length functions compared as `= 0`, `<= 0`, `< 1`, `<> 0`, `> 0` or `>= 1`).

Texts that repeat stay in memory decompressed while there is room, so repeated scans can reuse them. All databases share the limit set by `SET GLOBAL sdb_object_cache_size = <bytes>`. A smaller value saves memory and makes repeated reads slower. Setting `0` restores the default of an eighth of `memory_limit`, at least 256 MB.

Once this memory is full, data read afterwards is not kept. Data that is kept leaves, least recently used first, when memory runs short, when `sdb_object_cache_size` is lowered, or when a compaction needs the room. Data a query still reads stays in memory and counts toward `memory_limit` until the query releases it.

<a id="segments-and-row-groups"></a>

## Inspecting storage

A column is compressed in **row groups** of `row_group_size` rows (122,880 by default) and stored in **segments**, one for every row group, or several where the column is nested. [`pragma_storage_info`](../reference/settings.md#storage-information) lists the segments of a table or an index: the rows each one holds (`start`, `count`), its position (`block_offset`), and how it is stored (`compression`). The rows a table still holds in memory appear as `Uncompressed` until the table writes them to disk, which `VACUUM (FLUSH_TABLE)` does at once:

<SqlLogicTest id="data/compression/segments" />

| `compression` | Meaning |
| :--- | :--- |
| `Constant` | one value for all rows, or only `NULL`s |
| `Numbers` | compressed numbers, booleans, dates, times, UUIDs and enums, and the lengths of lists |
| `Texts` | compressed texts, `JSON` and `BYTEA` values |
| `Nulls` | which rows are `NULL`, with `VALIDITY` as `segment_type`, for a column that stores them apart from its values |
| `Uncompressed` | plain values: numbers that compression would not make smaller, vectors with `compression = false`, and rows in memory |

With `include_segment_info := true`, `segment_info` starts with the size of the segment in bytes (`byte_size: N`), and for `Numbers` and `Texts` it ends with the encodings that the server chose for this segment (`encoding: ...`). They are not names that an option takes.

To find out what `compact` saves, load the same sample into a `default` and a `compact` table, and compare the bytes per column:

<SqlLogicTest id="data/compression/sizes" hideResult />
