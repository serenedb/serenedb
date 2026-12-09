---
title: Importing Data
sidebar_label: Overview
description: Choose how to load data into SereneDB, from bulk file imports in Parquet, Arrow, CSV, JSON or Avro to COPY and INSERT statements.
sidebar_position: 1
redirect_from:
- /docs/guides/import/overview
- /docs/guides/performance/import
- /docs/preview/guides/performance/import
- /docs/stable/guides/performance/import
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The first step to using a database system is to insert data into that system.
SereneDB can directly connect to many popular data sources, such as file formats, cloud storage and database systems, and offers several data ingestion methods that allow you to easily and efficiently fill up the database.
On this page, we provide an overview of these methods so you can select which one is best suited for your use case.

## Recommended Import Methods

When importing data from another system into SereneDB, we recommend the following order:

1. If the source system has a bulk export feature, export the data to Parquet, Arrow or CSV, then load it with SereneDB's [Parquet](../data_import_and_export/parquet/overview.md), [Arrow](../data_import_and_export/arrow/overview.md) or [CSV](../data_import_and_export/csv/overview.md) reader.
2. If that is not possible, stream the rows over the PostgreSQL [`COPY ... FROM STDIN`](../sql/statements/copy/index.md#stdin-and-stdout) protocol, in the `text`, `csv`, `binary`, `json` or Arrow IPC stream (`arrows`) format. Every PostgreSQL driver exposes it, for example libpq's `PQputCopyData`, psycopg's `copy`, JDBC's `CopyManager` or Go's `pq.CopyIn`, and it is far faster than row-by-row `INSERT`s.

Avoid looping row-by-row (tuple-at-a-time): performing row-by-row inserts, even with prepared statements, is detrimental to performance and results in slow load times. Prefer bulk operations instead.

<DocCallout type="bestPractice">
Unless your data is small (`<100k rows`), avoid using inserts in loops. See the [`INSERT` statement page](../data_import_and_export/insert.md) for more detail.
</DocCallout>

## Reading compressed files

`read_csv`, `read_json`, `read_parquet`, `read_avro`, `read_text` and `read_blob` accept `file_compression`. With the default `auto`, the reader checks the first bytes of each file ending in `.gz` or `.zst`. It decompresses the file when the signature matches. An ordinary file with either suffix keeps its original contents.

Use `file_compression = 'gzip'` or `'zstd'` to select a decoder regardless of the name. Use `read_blob('orders.csv.gz', file_compression = 'none')` to read the compressed bytes. The `size` column gives the physical size on disk in all modes. CSV and JSON also accept `compression` as an alias. Both options can select a codec registered by an extension when reading CSV or JSON files.

`read_json` recognizes GeoJSON features in `.geojson` and `.geojsonl` files, including files with an additional `.gz` or `.zst` suffix. Pass `geojson=false` to read the original JSON structure.

Parquet needs random access to its footer. Use Parquet's internal column compression when the file must remain directly readable.

## `INSERT` Statements

`INSERT` statements are the standard way of loading data into a database system. They are suitable for quick prototyping, but should be avoided for bulk loading as they have significant per-row overhead.

<SqlLogicTest id="data_import_and_export/overview/example_001" />

For a more detailed description, see the [page on the `INSERT` statement](../data_import_and_export/insert.md).

## File Loading: Relative Paths

Use the configuration option [`file_search_path`](../configuration/overview.md#files-object-stores-and-caching) to configure to which "root directories" relative paths are expanded on.
If `file_search_path` is not set, the working directory is used as the basis for relative paths.

## File Formats

### CSV Loading

Data can be efficiently loaded from CSV files using several methods. The simplest is to use the CSV file's name:

<SqlLogicTest id="data_import_and_export/overview/example_002" />

Alternatively, use the [`read_csv` function](../data_import_and_export/csv/overview.md) to pass along options:

<SqlLogicTest id="data_import_and_export/overview/example_003" />

Or use the [`COPY` statement](../sql/statements/copy/index.md#copy--from):

<SqlLogicTest id="data_import_and_export/overview/example_004" />

It is also possible to read data directly from **compressed CSV files** (e.g., compressed with [gzip](https://www.gzip.org/)):

<SqlLogicTest id="data_import_and_export/overview/example_005" />

SereneDB can create a table from the loaded data using the [`CREATE TABLE ... AS SELECT` statement](../sql/statements/create_table/index.md#create-table--as-select-ctas):

<SqlLogicTest id="data_import_and_export/overview/example_006" />

For more details, see the [page on CSV loading](../data_import_and_export/csv/overview.md).

### Parquet Loading

Parquet files can be efficiently loaded and queried using their filename:

<SqlLogicTest id="data_import_and_export/overview/example_007" />

Alternatively, use the [`read_parquet` function](../data_import_and_export/parquet/overview.md):

<SqlLogicTest id="data_import_and_export/overview/example_008" />

Or use the [`COPY` statement](../sql/statements/copy/index.md#copy--from):

<SqlLogicTest id="data_import_and_export/overview/example_009" />

For more details, see the [page on Parquet loading](../data_import_and_export/parquet/overview.md).

### JSON Loading

JSON files can be efficiently loaded and queried using their filename:

<SqlLogicTest id="data_import_and_export/overview/example_010" />

Alternatively, use the [`read_json_auto` function](../data_import_and_export/json/overview.md):

<SqlLogicTest id="data_import_and_export/overview/example_011" />

Or use the [`COPY` statement](../sql/statements/copy/index.md#copy--from):

<SqlLogicTest id="data_import_and_export/overview/example_012" />

For more details, see the [page on JSON loading](../data_import_and_export/json/overview.md).

### Arrow Loading

Arrow IPC files and streams can be loaded and queried using their filename:

<SqlLogicTest id="data_import_and_export/overview/example_014" />

Alternatively, use the [`read_arrow` function](../data_import_and_export/arrow/overview.md#reading-arrow-files):

<SqlLogicTest id="data_import_and_export/overview/example_015" />

Or use the [`COPY` statement](../sql/statements/copy/index.md#copy--from):

<SqlLogicTest id="data_import_and_export/overview/example_016" />

For more details, see the [page on Arrow](../data_import_and_export/arrow/overview.md).

### Avro Loading

Avro files can be loaded and queried using their filename:

<SqlLogicTest id="data_import_and_export/overview/example_018" />

Alternatively, use the [`read_avro` function](../data_import_and_export/avro/overview.md#reading-avro-files):

<SqlLogicTest id="data_import_and_export/overview/example_019" />

Or use the [`COPY` statement](../sql/statements/copy/index.md#copy--from):

<SqlLogicTest id="data_import_and_export/overview/example_020" />

For more details, see the [page on Avro](../data_import_and_export/avro/overview.md).

### Markdown Loading

Markdown files are read a row per file, per section or per block, for example the headings of a file:

<SqlLogicTest id="data_import_and_export/overview/example_017" />

For more details, see the [page on Markdown files](../data_import_and_export/markdown/overview.md).

### Returning the Filename

In SereneDB the CSV, JSON, Parquet, Arrow and Avro readers support the `filename` virtual column:

<SqlLogicTest id="data_import_and_export/overview/example_013" />
