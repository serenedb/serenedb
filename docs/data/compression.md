---
redirect_from:
    - /docs/sql/indexes/inverted/columnstore
title: Columnstore Storage & Compression
description: "Choose how table columns are compressed: let auto pick a codec or name one such as zstd with USING COMPRESSION. Check codecs with pragma_storage_info."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Tables, and the `INCLUDE`d columns of an inverted index, store their columns compressed. This page covers which codecs are available, how to choose one, and how to see what a table uses.

## Segments and row groups

A column is compressed in **row groups** of `row_group_size` rows (122,880 by default) and stored in **segments**, which [`pragma_storage_info`](#inspecting-storage) lists. A table's [`block_size`](../search/visibility-and-maintenance.md#performance) sets how large its text segments get: a smaller value reads less around a single row and compresses a little worse.

A list or map column whose values repeat, such as attribute maps shared by every record of the same resource, takes little more space than its distinct values, and expressions over it get cheaper the more its values repeat.

## Codecs

A column's codec is either picked automatically (`auto`, the default) or named explicitly:

| Codec | Types | Suits |
| :--- | :--- | :--- |
| `uncompressed` | any | values that do not compress; the fastest to write and read, the largest |
| `alp` | floating point | decimal-like values, such as prices and measurements |
| `alprd` | floating point | values with many significant digits |
| `roaring` | boolean / `NULL` flags | flags that are mostly one value, or clustered |
| `bitpacking` | numeric / boolean | values in a narrow range, and values written in order, such as timestamps, row ids and sequences |
| `delta` | numeric | sorted or clustered values; smaller than `bitpacking` on them, slower to scan |
| `rle` | numeric / boolean | long runs of repeated values |
| `dict` | numeric | few distinct wide values, such as repeated hashes |
| `lz4`, `delta_lz4`, `rle_lz4`, `dict_lz4` | numeric | the same, smaller, slower to decode |
| `zstd`, `delta_zstd`, `rle_zstd`, `dict_zstd` | numeric | the same, smaller still, several times slower to decode |
| `dict_fsst` | text | values that repeat; fast filters and single-row reads |
| `fsst` | text | values that seldom repeat; reading a few rows costs little |
| `dict_lz4` | text | values that repeat; scans faster than `dict_fsst`, stores more |
| `dict_zstd` | text | values that repeat and are seldom read; the smallest, the slowest to decode |
| `lz4` | text | long text with few repeats that queries read whole; reads single rows slowly |
| `zstd` | text | long text that is seldom read; smaller than `lz4`, slower to decode |

A row group whose values are all equal is stored as `constant` whatever the codec, and so is a text row group of only `NULL`s.

Filters and expressions on a text column stored with a dictionary codec (`dict_fsst`, `dict_lz4`, `dict_zstd`) get cheaper the more its values repeat, and so do filters on a `UUID` column stored with `dict`. `MIN` and `MAX` do too where the values are stored in order: `dict_fsst` always stores them so, `dict_lz4` and `dict_zstd` where that takes less space.

Queries that need each value of a column only once, such as `SELECT DISTINCT country` or `count(DISTINCT country)`, take the values from the dictionary of a row group and don't look at its rows ([what counts as such a query](../analytics/performance/query-plans.md#explain-analyze)). On a local disk they then also leave out most of what tells which row has which value: nearly the whole column if it has few different values.

Queries that use only the lengths of a text column's values (`length`, `char_length`, `character_length`, `len`, `octet_length`, `strlen`, comparisons with `''`) or their first characters (`left`, `substring` from constant positions) take less time than reading the values. On a local disk, comparisons with `''` and the length tests that mean the same (any of these length functions compared as `= 0`, `<= 0`, `< 1`, `<> 0`, `> 0` or `>= 1`) read only the sizes of the values with every text codec, and `octet_length`, `strlen` and the character lengths of ASCII-only values do so over `uncompressed`, `lz4`, `zstd`, `dict_lz4` and `dict_zstd` columns.

Decompressed data stays in memory while there is room, so repeated scans and lookups can reuse it. All databases share the limit set by `SET GLOBAL sdb_object_cache_size = <bytes>`. A smaller value saves memory and makes repeated reads slower. Setting `0` restores the default of an eighth of `memory_limit`, at least 256 MB.

`GROUP BY`, `DISTINCT` and joins with text columns stored with a dictionary codec take less time and less memory while those columns are in this memory, the more so the longer the texts are. A `GROUP BY` or `DISTINCT` saves the most if the query reads few of its texts afterwards, as with a count of the groups, a `HAVING` or a small `LIMIT`. If the query returns all of them or computes something from each, the groups keep copies, and only the time to hash the texts is saved. This needs a `memory_limit` that leaves the query room for all its rows. The data they use stays in memory until the query has returned its last row: at most an eighth of the server's `memory_limit` for all queries together, and at most an eighth of a session's own `memory_limit` for the queries of that session.

Once this memory is full, data read afterwards is not kept. Data that is kept leaves, least recently used first, when memory runs short, when `sdb_object_cache_size` is lowered, or when a compaction needs the room. When the server's memory is full, a query takes this memory before it writes to the temporary directory, down to 5% of the server's `memory_limit`, and less when the query itself decompresses more while it writes. Data a query still reads stays in memory and counts toward `memory_limit` until the query releases it.

## How `auto` chooses

`auto` picks a codec for every row group: the candidate that stores it smallest, a codec that reads slower counting as somewhat larger. A row group that compression would make larger is stored `uncompressed`.

- **Text:** a column whose values repeat takes `dict_fsst` or `dict_lz4`, one whose values seldom repeat `fsst` or `dict_fsst`. `auto` never picks `zstd` for text: it is 10-25% smaller than the `lz4` codecs but decodes about three times slower, so [name `dict_zstd`](#choosing-a-codec) on text columns that queries seldom read.
- **Numbers:** integers, decimals, dates and timestamps (128-bit integers and `UUID` included) choose among `bitpacking`, `rle` and `dict` and their `lz4` and `zstd` forms; floating point among `alp`, `alprd`, `bitpacking`, `rle` and `dict`; booleans among `bitpacking`, `rle` and `roaring`. `delta` and its forms are never picked: name one where size matters more than scan speed.
- **When rows are written:** a statement that writes its rows straight to disk (see [Write memory](../search/visibility-and-maintenance.md#write-memory)) compresses for speed; the background write of the rows a table holds in memory, and compaction, spend more time to store them smaller.

A filter on an integer of up to 64 bits, a decimal of up to 18 digits, a date or a timestamp is cheap on a sorted or clustered column: rows that cannot match are skipped without being read.

## Choosing a codec

Name the codec on the column with `USING COMPRESSION`, optionally with a level in parentheses, as in `USING COMPRESSION zstd(compression_level = 9)`. A named codec is used as named, without comparing it to others, at its default level unless a level is given: 3 for `zstd` and `dict_zstd` on text columns, 1 for every other codec that takes one. `lz4`, `dict_lz4`, `delta_lz4` and `rle_lz4` take levels 1 to 12, `zstd`, `dict_zstd`, `delta_zstd` and `rle_zstd` 1 to 22; the other codecs take none. `lz4`, `zstd`, `dict_lz4` and `dict_zstd` name a text codec on a text column and a numeric one on a numeric column. A row group that a named numeric codec cannot store, such as one without repeated neighbours under `rle` or with too many distinct values under `dict`, is stored `uncompressed`.

<SqlLogicTest id="data/compression/example_001" />

`zstd` decodes several times slower than `fsst` or `lz4`, which shows on point lookups and cold scans. `lz4` on a text column reads single rows several times slower than `fsst` but scans faster: name it on long text that queries read whole.

A codec named on a list, map, struct, tuple or union column applies to the values inside it, a union's tag among them. A column whose values are all text takes the text codecs, and the codec then compresses every string inside it, the keys and the values of a map alike; a column whose values are all numbers takes the numeric codecs, such as `alp` on a `DOUBLE[]` column; a column that holds both, such as a `MAP(TEXT, INTEGER)`, takes the codecs both have: `uncompressed`, `lz4`, `zstd`, `dict_lz4` and `dict_zstd`. Naming `dict_zstd` on attribute maps that queries return but seldom filter on stores them smaller; leave the columns that queries search or filter on to `auto`.

On an inverted index, an `INCLUDE`d column takes the same names through `included (compression = '...')`, and a level through `compression_level`, as in `included (compression = 'dict_zstd', compression_level = 9)`:

<SqlLogicTest id="data/compression/example_002" />

An index stores no copy of its `INCLUDE`d columns: a codec named there applies to the table's column, overriding the column's own `USING COMPRESSION` for the rows written while the index exists. When this changes the column's codec or level, `CREATE INDEX` also writes the existing rows anew, which takes longer. Dropping the index hands the column back to its own declaration.

A codec named with `ALTER TABLE ... SET COMPRESSION` applies to the rows written afterwards; the existing rows keep their codecs until [background compaction](../search/visibility-and-maintenance.md#background-compaction) writes them anew with the column's codec. Rows that a statement wrote straight to disk likewise keep their faster codecs until then.

The global `force_compression` setting wins over `auto` and loses to a codec named on the column. A forced codec applies only to the columns it can store and leaves the others to `auto`: `rle` stores no text and `dictionary` is not a columnstore codec, so both leave text columns to `auto`, while `uncompressed` stores them as-is, and a codec for text only, such as `fsst`, leaves numeric columns to `auto`. A codec that cannot encode the column's values is rejected at `CREATE TABLE`, `ALTER TABLE` and `CREATE INDEX`.

The global `disabled_compression_methods` setting removes the compressions it lists from what `auto` considers, and a forced compression it disables falls back to `auto`. A text row group whose every candidate is disabled is stored `uncompressed`.

## Inspecting storage

[`pragma_storage_info`](../reference/settings.md#storage-information) lists every segment of a table or index with its codec (`compression`), its row range (`start`, `count`) and its position (`block_offset`); with `include_segment_info = true` it adds `segment_info`, which starts with the segment's size (`byte_size: N`) and goes on with details of the codec. The rows a table still holds in memory appear as `Uncompressed` segments without a size, and a column's NULL flags as rows with `segment_type = 'VALIDITY'`.

<SqlLogicTest id="data/compression/example_004" />
