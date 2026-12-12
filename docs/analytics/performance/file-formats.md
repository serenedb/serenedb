---
redirect_from:
- /docs/cookbook/performance/file_formats
- /docs/guides/performance/file-formats
- /docs/guides/performance/file_formats
- /docs/preview/guides/performance/file_formats
- /docs/stable/guides/performance/file_formats
title: "File Formats: Parquet and CSV performance tips"
sidebar_label: File Formats
description: "Choose between querying Parquet files in place and loading them into tables, pick row group and file sizes, and load compressed or many small CSV files."
split: page
sidebar_position: 2
---

import DocCallout from "@site/src/components/DocCallout";
import SqlLogicTest from "@site/src/components/SqlLogicTest";

## Handling Parquet Files

SereneDB has advanced support for Parquet files, which includes directly querying Parquet files.
When deciding on whether to query these files directly or to first load them to the database, you need to consider several factors.

### Reasons for Querying Parquet Files

**Availability of basic statistics:** Parquet files use a columnar storage format and contain basic statistics such as [zonemaps](./schema-and-indexes.md#zonemaps). Thanks to these features, SereneDB can leverage optimizations such as projection and filter pushdown on Parquet files. Therefore, workloads that combine projection, filtering, and aggregation tend to perform quite well when run on Parquet files.

**Storage considerations:** Loading the data from Parquet files will require approximately the same amount of space for the SereneDB tables. Therefore, if the available disk space is constrained, it is worth running the queries directly on Parquet files.

### Reasons against Querying Parquet Files

**Lack of distinct-value statistics:** A SereneDB table knows how many distinct values a column holds from a single-column key, a foreign key or an index without a tokenizing dictionary on it, and from a [`distinct`](../../reference/sql/statements/create-index.md#include-columns) count an index keeps for it; Parquet files have no such counts. These improve the accuracy of cardinality estimates, and are especially important if the queries contain a large number of join operators.

**Tip.** If you find that SereneDB produces a suboptimal join order on Parquet files, try loading the Parquet files to SereneDB tables. The improved statistics likely help obtain a better join order.

**Repeated queries:** If you plan to run multiple queries on the same dataset, it is worth loading the data into SereneDB. The queries will always be somewhat faster, which over time amortizes the initial load time.

**High decompression times:** Some Parquet files are compressed using heavyweight compression algorithms such as gzip. In these cases, querying the Parquet files will necessitate an expensive decompression time every time the file is accessed. Meanwhile, lightweight compression methods like Snappy, LZ4, and zstd, are faster to decompress. You may use the [`parquet_metadata` function](../../data/formats/parquet-metadata-and-encryption.md#row-groups-and-column-statistics-parquet_metadata) to find out the compression algorithm used.

<DocCallout type="bestPractice">

If you have the storage space available, and have a join-heavy workload and/or plan to run many queries on the same dataset, load the Parquet files into the database first. The compression algorithm and the row group sizes in the Parquet files have a large effect on performance: study these using the [`parquet_metadata` function](../../data/formats/parquet-metadata-and-encryption.md#row-groups-and-column-statistics-parquet_metadata).

</DocCallout>

### The Effect of Row Group Sizes

SereneDB works best on Parquet files with row groups of 100K-1M rows each. The reason for this is that SereneDB can only [parallelize over row groups](./index.md#parallelism-multi-core-processing) – so if a Parquet file has a single giant row group it can only be processed by a single thread. You can use the [`parquet_metadata` function](../../data/formats/parquet-metadata-and-encryption.md#row-groups-and-column-statistics-parquet_metadata) to figure out how many row groups a Parquet file has. When writing Parquet files, use the [`row_group_size`](../../reference/sql/statements/copy.md#parquet-options) option.

Very small row groups (below a few thousand rows) carry a large amount of per-row-group overhead and can make queries several times slower, while above roughly 100K rows the effect of further increasing the row group size is small.

### Parquet File Sizes

SereneDB can also parallelize across multiple Parquet files. It is advisable to have at least as many total row groups across all files as there are CPU threads. For example, with a machine having 10 threads, both 10 files with 1 row group or 1 file with 10 row groups will achieve full parallelism. It is also beneficial to keep the size of individual Parquet files moderate.

<DocCallout type="bestPractice">

The ideal range is between 100 MB and 10 GB per individual Parquet file.

</DocCallout>

### Hive Partitioning for Filter Pushdown

When querying many files with filter conditions, performance can be improved by using a [Hive-format folder structure](../../data/partitioned-files.md) to partition the data along the columns used in the filter condition. SereneDB will only need to read the folders and files that meet the filter criteria. This can be especially helpful when querying remote files.

### More Tips on Reading and Writing Parquet Files

For tips on reading and writing Parquet files, see [Read and Write Parquet Files with SQL](../../data/formats/parquet.md).

## Loading CSV Files

CSV files are often distributed in compressed format such as GZIP archives (`.csv.gz`). SereneDB can decompress these files on the fly. In fact, this is typically faster than decompressing the files first and loading them due to reduced IO.

| Schema | Load time |
|---|--:|
| Load from GZIP-compressed CSV files (`.csv.gz`) | 107.1 s |
| Decompressing (using parallel `gunzip`) and loading from decompressed CSV files | 121.3 s |

`COPY ... TO` a compressed CSV, text, binary or JSON file (`COMPRESSION gzip` or `zstd`, or a file name ending in `.gz` or `.zst`) compresses the file on all threads. Reading such a file decompresses it on all threads when it is a zstd file made of several frames that each record their uncompressed size, as the zstd files SereneDB writes are. A gzip file, or a zstd file of a single frame, is decompressed by one thread, so zstd is the faster choice for compressed files that SereneDB reads again.

### Loading Many Small CSV Files

The [CSV reader](../../data/formats/csv.md) runs the CSV sniffer on all files. For many small files, this may cause an unnecessarily high overhead. A potential optimization to speed this up is to turn the sniffer off. Assuming that all files have the same CSV dialect and column names/types, get the sniffer options as follows:

<SqlLogicTest id="analytics/performance/file-formats/example_001" />

Then, you can adjust the `read_csv` command, by e.g., applying [filename expansion (globbing)](../../reference/sql/functions/pattern-matching.md#globbing), and run with the rest of the options detected by the sniffer:

<SqlLogicTest id="analytics/performance/file-formats/example_002" />
