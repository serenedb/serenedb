---
redirect_from:
    - /docs/cookbook/file_formats/file_access
    - /docs/cookbook/file_formats/read_file
    - /docs/data_import_and_export/insert
    - /docs/data_import_and_export/overview
    - /docs/guides/file_formats/file_access
    - /docs/preview/guides/file_formats/file_access
    - /docs/stable/guides/file_formats/file_access
    - /docs/guides/file_formats/read_file
    - /docs/guides/import/read_file
    - /docs/preview/guides/file_formats/read_file
    - /docs/stable/guides/file_formats/read_file
    - /docs/guides/import/overview
    - /docs/guides/performance/import
    - /docs/preview/guides/performance/import
    - /docs/stable/guides/performance/import
title: Load and query data
description: "Pick a way to get data into SereneDB: query files in place, load them with COPY or CREATE TABLE AS, stream rows over COPY FROM STDIN, or use INSERT."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

SereneDB reads data files where they lie, from local disk or from cloud storage, and it loads their rows into tables. This page compares the ways to bring data in, shows the short form for each file format, and explains how SereneDB resolves file paths.

<a id="recommended-import-methods"></a>

## Choose a loading method

When the data sits in another system, try these routes in this order:

1. Export it in bulk to Parquet, Arrow or CSV files, if the source can do that, and read the files with the [Parquet](formats/parquet.md), [Arrow](formats/arrow.md) or [CSV](formats/csv.md) reader.
2. Otherwise send the rows through the PostgreSQL [`COPY ... FROM STDIN`](../reference/sql/statements/copy.md#stdin-and-stdout) protocol. It accepts the `text`, `csv`, `binary` and `json` formats and the Arrow IPC stream format (`arrows`). Every PostgreSQL driver offers it, for example `PQputCopyData` in libpq, `copy` in psycopg, `CopyManager` in JDBC and `pq.CopyIn` in Go, and it loads far faster than one `INSERT` per row.

Sending one row at a time, even through a prepared statement, makes a load slow. Load in bulk whenever you can.

<DocCallout type="bestPractice">
Keep `INSERT` statements in a loop for small data, below roughly 100,000 rows. See [Load rows with `INSERT`](#load-rows-with-insert) for the reasons.
</DocCallout>

<a id="file-formats"></a>

## Query and load files

Each file reader works the same way: name the file in `FROM` and SereneDB picks the reader from the file's extension, or call the reader function to pass options, or load the rows into a table with [`COPY ... FROM`](../reference/sql/statements/copy.md#copy--from).

<a id="csv-loading"></a>

### CSV

Query a CSV file by its name:

<SqlLogicTest id="data/index/csv_by_name" />

Call [`read_csv`](formats/csv.md) to set options:

<SqlLogicTest id="data/index/csv_read_csv" />

Load the rows into an existing table with `COPY`:

<SqlLogicTest id="data/index/csv_copy" />

A compressed file reads the same way, for example one compressed with [gzip](https://www.gzip.org/):

<SqlLogicTest id="data/index/csv_gzip" />

Create a table from the file's rows with [`CREATE TABLE ... AS SELECT`](../reference/sql/statements/create-table.md#create-table--as-select-ctas):

<SqlLogicTest id="data/index/csv_ctas" />

The [CSV page](formats/csv.md) covers the reader's options and detection.

<a id="parquet-loading"></a>

### Parquet

Query a Parquet file by its name:

<SqlLogicTest id="data/index/parquet_by_name" />

Call [`read_parquet`](formats/parquet.md) to set options:

<SqlLogicTest id="data/index/parquet_read" />

Load the rows into an existing table with `COPY`:

<SqlLogicTest id="data/index/parquet_copy" />

The [Parquet page](formats/parquet.md) has the details.

<a id="json-loading"></a>

### JSON

Query a JSON file by its name:

<SqlLogicTest id="data/index/json_by_name" />

Call [`read_json_auto`](formats/json.md#read-parameters) to set options:

<SqlLogicTest id="data/index/json_read" />

Load the rows into an existing table with `COPY`:

<SqlLogicTest id="data/index/json_copy" />

The [JSON page](formats/json.md) has the details.

<a id="arrow-loading"></a>

### Arrow

Query an Arrow IPC file or stream by its name:

<SqlLogicTest id="data/index/arrow_by_name" />

Call [`read_arrow`](formats/arrow.md#reading-arrow-files) to set options:

<SqlLogicTest id="data/index/arrow_read" />

Load the rows into an existing table with `COPY`:

<SqlLogicTest id="data/index/arrow_copy" />

The [Arrow page](formats/arrow.md) has the details.

<a id="avro-loading"></a>

### Avro

Query an Avro file by its name:

<SqlLogicTest id="data/index/avro_by_name" />

Call [`read_avro`](formats/avro.md#reading-avro-files) to set options:

<SqlLogicTest id="data/index/avro_read" />

Load the rows into an existing table with `COPY`:

<SqlLogicTest id="data/index/avro_copy" />

The [Avro page](formats/avro.md) has the details.

<a id="markdown-loading"></a>

### Markdown

SereneDB reads a Markdown file as one row per file, per section or per block. This query lists the headings of a file:

<SqlLogicTest id="data/index/markdown_sections" />

The [Markdown page](formats/markdown.md) has the details, and [Markdown functions](../reference/sql/functions/markdown.md) convert the text to HTML or plain text and extract its links and tables.

<a id="returning-the-filename"></a>

### Excel

SereneDB doesn't read or write Excel files. `read_xlsx` doesn't exist, and `COPY ... TO 'out.xlsx'` fails with `COPY format "xlsx" does not exist`. Excel opens and saves [CSV](formats/csv.md) files, so exchange data with Excel as CSV.

### The `filename` column

The CSV, JSON, Parquet, Arrow and Avro readers have a `filename` column that holds the path of the file each row came from. `SELECT *` leaves it out, so name it to get it:

<SqlLogicTest id="data/index/filename_column" />

<a id="file-loading-relative-paths"></a>

## File paths

### Relative paths

A path that doesn't start with `/` is relative. SereneDB looks it up in the directories of the [`file_search_path`](../reference/settings.md#files-object-stores-and-caching) setting, a comma-separated list, and takes the first directory that holds the file. When the setting is empty, which is its default, a relative path starts from the working directory of the SereneDB server process.

<SqlLogicTest id="data/index/relative_path" />

### `file:` URLs

A local file can also be named with a `file:` URL. These forms work:

- `file:/some/path`, with no host
- `file:///some/path`, with an empty host
- `file://localhost/some/path`, with `localhost` as the host

<SqlLogicTest id="data/index/file_url" />

SereneDB infers the format and compression from the full local path of a `file:` URL, including any text after `?` or `#`.

These forms fail:

- `file:some/relative/path` is read as a plain relative path named `file:some/relative/path`, so no file matches it.
- `file://some/path` reads `some` as a host name and fails with an error.
- A host other than `localhost`, as in `file://otherhost/some/path`, fails with an error.

## Read whole files with `read_text` and `read_blob`

The [`read_text`](#read_text) and [`read_blob`](#read_blob) table functions return each file as one row, with all of its content in one value. Each takes one file name, a list of names or a glob pattern. Next to the content, each row holds the file's name, its size and the time it was last changed.

Both functions accept `file_compression`. With `auto`, decompress a `.gz` or `.zst` file if its signature matches the suffix. `gzip` and `zstd` force a codec. On standard input, `auto` recognizes gzip and zstd by their first bytes. `none` reads the original bytes. The `content` column holds the result, while `size` always gives the physical size of the file in bytes.

<SqlLogicTest id="data/read_compression/raw_bytes" />

### `read_text`

`read_text` returns the content as `VARCHAR`, one row per file:

<SqlLogicTest id="data/index/read_text" />

The content must be valid UTF-8. For a file that isn't, `read_text` fails with an error that suggests [`read_blob`](#read_blob).

`read_text` can also read from a pipe, such as `/dev/stdin`.

<DocCallout type="tip">

A file read with `read_text` can be at most 3.9 GiB.

</DocCallout>

### `read_blob`

`read_blob` returns the content as `BLOB`, so any bytes work:

<SqlLogicTest id="data/index/read_blob" />

<DocCallout type="tip">

A file read with `read_blob` can be at most 3.9 GiB.

</DocCallout>

<a id="schema"></a>

### Output columns

Both functions return the same columns:

<SqlLogicTest id="data/index/read_file_schema" />

### Hive partitioning

Both functions read [Hive-partitioned](./partitioned-files.md) folders and add the partition keys as columns:

<SqlLogicTest id="data/index/read_file_hive" />

<a id="handling-missing-metadata"></a>

### Missing metadata

If the file system can't report the size or the change time of a file, the value is `NULL`. Files read over HTTP, for example, may come without a valid change time.

<a id="support-for-projection-pushdown"></a>

### Read only the metadata

SereneDB reads a file's content only when the query uses the `content` column. A query that selects `filename`, `size` and `last_modified` of a whole directory of large files returns quickly, because it never reads their data.

Conditions on `filename`, `size` and `last_modified` are checked before a file's content is read, so only the content of the files that pass them is read:

<SqlLogicTest id="data/index/read_file_skip" />

A query with `LIMIT` reads only as many files as it returns. A query that keeps the first rows of an `ORDER BY` on `filename`, `size` or `last_modified`, such as the five largest files, reads the content of only those rows.

### Read many files

SereneDB reads several files at the same time, so their rows come back in any order. To get them in the order of the file list, turn on `preserve_insertion_order` (see [Insertion order](../reference/postgresql-compatibility/behavior-differences.md#insertion-order)), or sort them with `ORDER BY`.

A file's content stays in memory while its row is processed. When the files being read at the same time would take more than a quarter of the [memory limit](../reference/settings.md#memory-limit), SereneDB reads fewer of them at a time, down to one.

<a id="insert-statements"></a>

## Load rows with `INSERT`

An `INSERT` statement lists the rows to add in the statement itself. It is the simplest way to put a few rows into a table and works well for trying things out:

<a id="syntax"></a>

<SqlLogicTest id="data/index/insert_rows" />

Every statement is parsed and run on its own, and that cost per statement makes a long series of small `INSERT`s a slow way to load many rows.

<DocCallout type="bestPractice">
To load more than a few rows, don't run `INSERT` in a loop. Put as many rows as you can into each statement, or use one of the [bulk methods](#choose-a-loading-method) above.
</DocCallout>

If you do run `INSERT` in a loop, run the loop inside one transaction. Outside a transaction each statement commits on its own, and each commit waits until its changes are safely on disk. That wait, repeated for every row, slows a load down a lot.

<DocCallout type="tip">
    Wrap an `INSERT` loop in `BEGIN TRANSACTION` and `COMMIT`.
</DocCallout>

The [`INSERT` statement page](../reference/sql/statements/insert.md) describes the full syntax with a diagram.
