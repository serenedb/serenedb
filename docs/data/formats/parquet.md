---
redirect_from:
    - /docs/data_import_and_export/parquet/overview
    - /docs/data_import_and_export/parquet/tips
    - /docs/cookbook/file_formats/read-parquet-file
    - /docs/cookbook/file_formats/parquet_import
    - /docs/cookbook/file_formats/parquet_export
    - /docs/cookbook/file_formats/query_parquet
    - /docs/guides/file_formats/parquet_import
    - /docs/guides/import/parquet_import
    - /docs/preview/guides/file_formats/parquet_import
    - /docs/stable/guides/file_formats/parquet_import
    - /docs/guides/file_formats/parquet_export
    - /docs/guides/import/parquet_export
    - /docs/preview/guides/file_formats/parquet_export
    - /docs/stable/guides/file_formats/parquet_export
    - /docs/guides/file_formats/query_parquet
    - /docs/guides/import/query_parquet
    - /docs/preview/guides/file_formats/query_parquet
    - /docs/stable/guides/file_formats/query_parquet
title: "Read Parquet files with SQL from psql"
sidebar_label: Parquet
description: "Read a Parquet file with plain SQL from psql or any Postgres driver. Check its schema, query it on disk, S3 or HTTPS, and search its text with BM25."
sidebar_position: 4
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<a id="parquet-files"></a>

A Parquet file is binary and columnar, and it stores its own schema and per-column statistics, so a text editor shows nothing useful: you read it with a program that understands the format. With SereneDB that program is a single `SELECT` from `psql` or any Postgres driver. SereneDB reads the file where it is, on local disk, in S3 or over HTTPS, without an import step.

<a id="examples"></a>

Put the file's path where a table name would go:

<SqlLogicTest id="data/formats/parquet/first_query" />

The sections below create this sample file and then cover reading, loading and searching Parquet files. SereneDB also writes Parquet with `COPY ... TO`, which [Write Parquet files](#writing-to-parquet-files) covers.

To search Parquet files in S3 without loading them, see [data lake search engine](https://serenedb.com/use-cases/search-over-data-lake).

## Read a Parquet file in one query

SereneDB reads a Parquet file when you put its path in the `FROM` clause. The steps below start a server, create a small file, and read it back.

### Start SereneDB with your files mounted

SereneDB reads files on the server side, so a path in your SQL is a path inside the container. Mount the folder that holds your Parquet files and connect with `psql`:

```bash
mkdir -p data && chmod a+rwx data

docker run -d --name serenedb -p 7890:7890 \
  -e SERENEDB_HOST_AUTH_METHOD=trust \
  -v "$PWD/data":/data \
  serenedb/serenedb

psql -h localhost -p 7890 -U postgres
```

A file at `./data/events.parquet` on your machine is then `/data/events.parquet` in SQL. Inside the container SereneDB runs as an unprivileged user: it needs read access to your files, and write access to the folder only for the examples below that write files with `COPY … TO`. To read only, skip the `chmod` and mount the folder with `:ro`. See [Docker](../../get-started/install/docker.md) and [psql](../../integrations/sql-clients/psql.md) for the other options.

### Make a sample file

The examples on this page read a small file of support tickets. To follow along without a file of your own, have SereneDB write it into the mounted folder:

<SqlLogicTest id="data/formats/parquet/make_sample" />

`COPY … (FORMAT parquet)` is how SereneDB writes Parquet; [Write Parquet files](#writing-to-parquet-files) covers its options.

### Read the rows

A path that ends in `.parquet` can stand in for a table name:

<SqlLogicTest id="data/formats/parquet/read_rows" />

The `read_parquet` function does the same and also reads files with any other extension. Filters, ordering and joins work as they do on a table:

<SqlLogicTest id="data/formats/parquet/read_filtered" />

A file whose name does not end in `.parquet`, such as `tickets.parq`, needs `read_parquet`. In the `FROM` clause alone it fails with `No reader can read the file`.

## Look inside the file: columns, types, row groups and statistics

SereneDB shows a Parquet file's schema with `DESCRIBE`, a per-column profile with `SUMMARIZE`, and the file's internal layout with `parquet_metadata`. Together they answer what a Parquet viewer would show you.

Column names and types:

<SqlLogicTest id="data/formats/parquet/describe" />

Minimum, maximum and the share of NULLs for every column ([`SUMMARIZE`](../../reference/sql/statements/summarize.md) also reports averages, quantiles and distinct counts):

<SqlLogicTest id="data/formats/parquet/summarize" />

The row groups, with the physical type, compression and min/max statistics of each column chunk:

<SqlLogicTest id="data/formats/parquet/metadata" />

Those statistics are why a filtered query on a large Parquet file can be fast. SereneDB reads only the columns a query uses, and it can skip row groups whose min/max range cannot match the filter ([Filters and row groups](#partial-reading)). A query over a whole file for nothing but `count(*)`, `count(column)`, and the `min` and `max` that the writer marked as exact reads no column at all. [Parquet Metadata](./parquet-metadata-and-encryption.md) lists every metadata function.

<a id="read-many-parquet-files-as-one-table"></a>

## Read many Parquet files as one table {#tips-for-reading-parquet-files}

`read_parquet` accepts a glob pattern or a list of paths and returns their rows as one result. To try it, split the sample file into one folder per product:

<SqlLogicTest id="data/formats/parquet/write_partitioned" />

A glob reads every file in the tree. With `hive_partitioning = true`, the `product=…` folder names become a `product` column:

<SqlLogicTest id="data/formats/parquet/read_glob_hive" />

`filename = true` adds the path each row came from:

<SqlLogicTest id="data/formats/parquet/read_glob_filename" />

A list reads the files it names, and a list of globs reads the files of several folders. The second query gets a `product` column, because its paths follow the `product=…` layout:

<SqlLogicTest id="data/formats/parquet/read_list" />

By default, the columns come from the first file. SereneDB matches the other files' columns by name, drops columns that only later files have, and fails the query when a file lacks a column the query reads.

<a id="use-union_by_name-when-loading-files-with-different-schemas"></a>

When files have different columns, `union_by_name = true` lines them up by name and fills the missing ones with NULL. Here a second file has a `team` column and no `priority`:

<SqlLogicTest id="data/formats/parquet/union_by_name" />

[Read options](#read_parquet-function) lists every parameter, and [Multiple Files](../many-files.md) and [Hive Partitioning](../partitioned-files.md) cover globs and partitions in depth.

## Read Parquet from S3 or over HTTPS

SereneDB reads `s3://` and `https://` paths with the same SQL as local files, including globs, filters and the metadata functions above.

For a private bucket, create a secret with your keys and region. `SCOPE` ties the secret to one bucket, so secrets for different buckets do not get in each other's way:

<SqlLogicTest id="data/formats/parquet/s3_secret" />

A public bucket needs no secret. A secret with the bucket's `REGION` saves the redirect to that region. This reads one file of Ookla's open data set on the AWS Registry of Open Data:

<SqlLogicTest id="data/formats/parquet/s3_public" />

An HTTPS URL needs no setup. This shows the columns of a public data set on Hugging Face:

<SqlLogicTest id="data/formats/parquet/https" />

See [S3 Parquet Import](../object-storage/index.md), [HTTP Parquet Import](../object-storage/http.md) and [AWS Credentials](../object-storage/credentials.md) for endpoints, other S3-compatible stores and the ways to pass credentials.

## Read it from Python or any Postgres client

SereneDB speaks the PostgreSQL wire protocol, so any Postgres driver can read a Parquet file: send the same SQL you would type in `psql`. With [psycopg](../../integrations/drivers/python.md):

```python
import psycopg

with psycopg.connect("host=localhost port=7890 user=postgres") as conn:
    rows = conn.execute(
        "SELECT id, priority, body FROM read_parquet('/data/tickets.parquet') "
        "WHERE product = %s ORDER BY id",
        ("search",),
    ).fetchall()

for row in rows:
    print(row)
```

```
(1, 'high', 'Search results are empty after the index rebuild')
(3, 'medium', 'Slow search when the query has many words')
(5, 'low', 'Typo on the search settings page')
```

Write the file path into the SQL text, as above, and pass values such as `product` as query parameters. The same query works from any language with a Postgres driver and from BI tools such as [DBeaver](../../integrations/sql-clients/dbeaver.md). If your code already reads Parquet with pandas or PyArrow, it keeps working on the same files.

<a id="inserts-and-views"></a>

## Keep it in place or load it

SereneDB can keep querying the file where it is, or copy its rows into a table. A view keeps the data in the file; a table stores a copy in SereneDB.

### Query it as a view

A view gives the file a name. The view stores the query and its [columns](../../reference/sql/statements/create-view.md#change-the-tables-behind-a-view) but no rows, so every query on it reads the rows that the file has at that moment:

<SqlLogicTest id="data/formats/parquet/view" />

### Load it into a table

`CREATE TABLE … AS` copies rows into a new table, and `INSERT INTO … SELECT` appends more:

<SqlLogicTest id="data/formats/parquet/load_table" />

[File Formats](../../analytics/performance/file-formats.md) explains when loading pays off.

### Load it into an existing table

A table whose columns come in another order, or that has columns the file lacks, takes the rows with `INSERT INTO … BY NAME`. Each column of the file goes to the table column of the same name, and the other table columns get their defaults:

<SqlLogicTest id="data/formats/parquet/insert_by_name" />

`COPY … FROM` reads a Parquet file too, and matches its columns to the table's by position. A column list after the table name sets which table columns receive the file's columns, in the file's order:

<SqlLogicTest id="data/formats/parquet/copy_from" />

Without the list, a file with a different number of columns fails the `COPY`, and the error shows both schemas:

<SqlLogicTest id="data/formats/parquet/copy_from_mismatch" />

Of the [read options](#read_parquet-function), `COPY ... FROM` takes `BINARY_AS_STRING`, `FILE_ROW_NUMBER` and `ENCRYPTION_CONFIG`. The others fail with `Unrecognized option`.

<a id="adjusting-the-schema-on-the-fly"></a>

### Change the schema while loading

A file can also load into a schema of your own, with more columns or wider types. Start with an empty row source that has the columns you want, and add the file's rows with `UNION ALL BY NAME`. The columns match by name, a column the file lacks stays `NULL`, and each column gets a type that holds the values of both sides:

<SqlLogicTest id="data/formats/parquet/adjust_schema" />

### Convert it to CSV

`COPY … TO` writes the result of any query to CSV. Spreadsheet tools such as Excel open the CSV file directly:

<SqlLogicTest id="data/formats/parquet/to_csv" />

## Search the text in a Parquet file with BM25

SereneDB can build an inverted index over a view of Parquet files and rank matches with BM25, without loading the rows into a table. This uses the `tickets` view created above.

Define how text is split into terms:

<SqlLogicTest id="data/formats/parquet/dictionary" />

Index the view. `body` gets full-text processing with the dictionary; `id` and `product` are indexed as exact values:

<SqlLogicTest id="data/formats/parquet/index" />

Query the index by name and order by relevance. Stemming lets "searches" match "search", and the ticket that also contains "slow" ranks first:

<SqlLogicTest id="data/formats/parquet/bm25" />

The index holds a snapshot of the files. After files are added, changed or removed behind the view, refresh it in one pass:

<SqlLogicTest id="data/formats/parquet/reindex" />

[Indexing External Data](../../search/files-and-data-lakes.md) and the [external data reference](../../search/files-and-data-lakes.md) cover phrase queries and filters. They also cover automatic refresh and indexes over S3.

The same index can also hold an embedding column from the Parquet file, for nearest-neighbor and hybrid search next to BM25. Cast the column to a fixed-size array such as `FLOAT[384]` in the view, because Parquet stores it as a list; see [Vector Search](../../search/vector-search.md) and [Hybrid Search](../../search/hybrid-search.md).

## Write Parquet files {#writing-to-parquet-files}

`COPY` writes a table or the result of a query to a Parquet file. A target name that ends in `.parquet` selects the format, and `FORMAT parquet` selects it for any other name:

<SqlLogicTest id="data/formats/parquet/write_table" />

The file keeps the column names and types, so reading it back gives the same columns. Columns of PostgreSQL types that Parquet has no type for are written as text; see [PostgreSQL types](#postgresql-types).

The rows can come from any query, so converting a CSV file to Parquet takes one statement. This one also writes the file without compression:

<SqlLogicTest id="data/formats/parquet/csv_to_parquet" />

### Compression

SereneDB compresses the column data of a Parquet file with `zstd`. `COMPRESSION` picks another codec from the list in [Write options](#tips-for-writing-parquet-files). `COMPRESSION_LEVEL` trades speed for size: a higher level makes a smaller file and takes longer to write.

<SqlLogicTest id="data/formats/parquet/write_compression" />

`lz4` and `lz4_raw` write the same codec. A codec Parquet has but SereneDB cannot write fails the `COPY`:

<SqlLogicTest id="data/formats/parquet/compression_unsupported" />

Each codec takes levels in its own range:

<SqlLogicTest id="data/formats/parquet/compression_level_range" />

`snappy` and `uncompressed` take no level. `parquet_metadata` shows the codec of each column chunk. Here `COMPRESSION_LEVEL 1` makes `zstd` write quickly, at some cost in size:

<SqlLogicTest id="data/formats/parquet/write_codecs" />

### Row groups {#selecting-a-row_group_size}

A Parquet file stores its rows in row groups, and each row group keeps min/max statistics for each of its columns. A reader skips the row groups whose statistics rule out its filter.

`ROW_GROUP_SIZE` sets how many rows a row group holds, 122,880 by default. The sizes are approximate: a row group can come out a few thousand rows larger or smaller, and the smallest row groups hold about 2,048 rows.

<SqlLogicTest id="data/formats/parquet/row_group_size" />

The size is a trade-off:

- Each row group has its own dictionaries and compressed pages, so larger row groups usually make a smaller file.
- A thread holds a row group in memory until it writes it, so larger row groups take more memory while writing.
- SereneDB reads the row groups of a file in parallel and skips those a filter rules out. Smaller row groups give it more to split and skip, but each one adds metadata to read.

A file should have at least as many row groups as the CPU threads that query it. More row groups than that speed up selective queries and slow down queries that read the whole file, such as aggregations. [Parquet File Sizes](../../analytics/performance/file-formats.md#parquet-file-sizes) covers how the number and size of files, their codec and their row groups affect speed.

<a id="the-row_groups_per_file-option"></a>

### Split the output into several files {#enabling-per_thread_output}

These options of `COPY ... TO` write a folder of Parquet files. The target path names the folder:

- `ROW_GROUPS_PER_FILE` starts a file after that many row groups.
- `FILE_SIZE_BYTES` starts a file once the current one reaches that size, such as `'256MB'`.
- `PER_THREAD_OUTPUT true` writes one file per thread, which is the fastest way to write a large result.
- `PARTITION_BY` writes one folder per value of the columns it names, as in [Read many Parquet files as one table](#tips-for-reading-parquet-files).

The files are named `data_0.parquet`, `data_1.parquet` and so on, and a glob reads them back as one table:

<SqlLogicTest id="data/formats/parquet/row_groups_per_file" />

Each file holds at most `ROW_GROUPS_PER_FILE` row groups, also while several threads write. A file can grow past `FILE_SIZE_BYTES` by up to one row group. When the number of files does not matter, `PER_THREAD_OUTPUT true` writes a large result fastest:

<SqlLogicTest id="data/formats/parquet/per_thread_output" />

### Version 2 data pages

`PARQUET_VERSION V2` writes version 2 data pages, with encodings such as `DELTA_BINARY_PACKED`. `parquet_file_metadata` shows the version of a file, and `parquet_metadata` the encodings of its column chunks:

<SqlLogicTest id="data/formats/parquet/write_v2" />

[Partitioned Writes](../partitioned-files.md) and [`COPY ... TO` options](../../reference/sql/statements/copy.md#copy--to-options) describe the options shared with the other formats, such as `OVERWRITE` and `FILENAME_PATTERN`.

### Key-value metadata

`KV_METADATA` stores your own key-value pairs in the file, such as the source of the data. `parquet_kv_metadata` reads them back as `bytea`, which `convert_from` turns into text:

<SqlLogicTest id="data/formats/parquet/kv_metadata" />

### Write options {#tips-for-writing-parquet-files}

`COPY ... TO` takes these options for Parquet files, beside the [options of every format](../../reference/sql/statements/copy.md#copy--to-options):

| Option | Default | Description |
| :-- | :-- | :-- |
| `COMPRESSION` | `zstd` | The codec of the column data: `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4` or `lz4_raw`. `CODEC` is another name for this option. |
| `COMPRESSION_LEVEL` | `3` for `zstd`, `6` for `gzip`, `8` for `brotli`, `1` for `lz4` | The level of the codec: -131072 to 22 for `zstd`, 0 to 9 for `gzip`, 0 to 11 for `brotli`, -65536 to 12 for `lz4` and `lz4_raw`. |
| `ROW_GROUP_SIZE` | `122880` | The number of rows to aim for in each row group. |
| `ROW_GROUP_SIZE_BYTES` | none | The size of a row group before compression to aim for, as a number of bytes or a string such as `'64MB'`. |
| `ROW_GROUPS_PER_FILE` | none | The number of row groups after which a file is full. The target becomes a folder of files. |
| `PARQUET_VERSION` | `V1` | `V2` writes version 2 data pages, with encodings such as `DELTA_BINARY_PACKED`. Other values fail. |
| `FIELD_IDS` | none | Field ids for the columns, as a struct such as `{id: 1, name: 2}`, or `auto` to number the columns and their nested fields in order. The [`schema` parameter](#choose-the-columns-with-schema) of `read_parquet` can read columns by these ids. |
| `KV_METADATA` | none | Key-value pairs to store in the file, as a struct. |
| `DICTIONARY_SIZE_LIMIT` | a fifth of the rows of the row group | The largest number of distinct values a column chunk keeps in a dictionary. A column with more values is written without one. `0` turns dictionaries off. |
| `STRING_DICTIONARY_PAGE_SIZE_LIMIT` | `1073741824` | The largest size in bytes of the dictionary of a text column, from 1 to 1073741824. |
| `DATA_PAGE_SIZE_LIMIT` | `104857600` | The largest size in bytes of a data page before compression, from 1 to 104857600. |
| `WRITE_BLOOM_FILTER` | `true` | Writes bloom filters for the column chunks that have a dictionary. |
| `BLOOM_FILTER_FALSE_POSITIVE_RATIO` | `0.01` | The share of lookups for an absent value that a bloom filter lets through, above 0 and up to 1. A lower ratio makes larger filters, up to 128 MiB for a column chunk. |
| `WRITE_TIMESTAMP_AS_INT96` | `false` | Writes timestamps as 96-bit `INT96` values, which SereneDB reads back as timestamps. |
| `TIMESTAMP_IS_ADJUSTED_TO_UTC` | `auto` | Marks timestamp columns as UTC. `auto` marks only `timestamptz` columns. With `true`, a `timestamp` column reads back as `timestamptz`. |
| `GEOPARQUET_VERSION` | `V1` | How `GEOMETRY` and [`GEOGRAPHY`](../../reference/sql/types/geography.md) columns are described: `V1` writes GeoParquet 1.0 metadata, `V2` writes GeoParquet 2.0 metadata and the Parquet geometry or geography type, `'BOTH'` writes GeoParquet 1.0 metadata and the Parquet type, and `NONE` writes the Parquet type alone. Only the Parquet type has a bounding box per row group, which lets a query with `&&` skip row groups. [Geometry columns](#geometry-columns) says which shapes each version can describe. |
| `SHREDDING` | automatic | The types in which `VARIANT` columns are stored, as a struct such as `{v: 'INTEGER'}`; see [`VARIANT`](../../reference/sql/types/variant.md). |
| `ENCRYPTION_CONFIG` | none | Encrypts the file; see [Parquet Encryption](./parquet-metadata-and-encryption.md). |

### Export a whole database

`EXPORT DATABASE` writes every table of a database as a Parquet file into a folder, together with `schema.sql`, which recreates the schema, and `load.sql`, which loads the files back:

<SqlLogicTest id="data/formats/parquet/export_database" />

See [`EXPORT DATABASE` and `IMPORT DATABASE`](../../reference/sql/statements/export-import-database.md).

### Send a Parquet file to the client

`COPY ... TO STDOUT (FORMAT parquet)` sends the whole file to the client, so `psql` can save it on your machine:

```bash
psql -h localhost -p 7890 -U postgres \
  -c "COPY (SELECT * FROM '/data/tickets.parquet') TO STDOUT (FORMAT parquet)" > tickets.parquet
```

The other direction does not work: `COPY ... FROM STDIN (FORMAT parquet)` fails, because a reader needs the end of a Parquet file before it can read any row. Copy the file to the server and use `COPY ... FROM '<path>'`. See [`STDIN` and `STDOUT`](../../reference/sql/statements/copy.md#stdin-and-stdout).

<a id="parameters"></a>
<a id="supported-features"></a>

## Read options {#read_parquet-function}

| Function | Description | Aliases |
| :-- | :-- | :-- |
| `read_parquet(path, ...)` | Reads one or more Parquet files as a table. `path` is a file path, a URL, a glob pattern or a list of them. | `parquet_scan` |

`read_parquet` takes these named parameters:

| Parameter | Type | Default | Description |
| :-- | :-- | :-- | :-- |
| `binary_as_string` | `BOOLEAN` | `false` | Reads binary columns as text, for files whose writer stored text as plain binary. |
| `encryption_config` | `STRUCT` | none | The key of an encrypted file; see [Parquet Encryption](./parquet-metadata-and-encryption.md). |
| `filename` | `BOOLEAN` | `false` | Adds a `filename` column with the path of the file each row came from. |
| `file_row_number` | `BOOLEAN` | `false` | Adds a `file_row_number` column with the position of each row in its file, counted from 0. |
| `hive_partitioning` | `BOOLEAN` | detected | Turns `key=value` folder names in the paths into columns. It is on when the paths follow that layout. |
| `hive_types` | `STRUCT` | none | The types of the partition columns, such as `{'year': 'SMALLINT'}`. |
| `hive_types_autocast` | `BOOLEAN` | `true` | Gives partition columns the type their values fit, such as `BIGINT`. With `false`, they are text. |
| `union_by_name` | `BOOLEAN` | `false` | Matches columns across files by name, and fills the columns a file lacks with `NULL`. |
| `schema` | `MAP` | none | The columns to return and where they come from; see [Choose the columns with `schema`](#choose-the-columns-with-schema). |
| `utf8_validation` | `VARCHAR` | `strict` | What a text value that is not valid UTF-8 does: `strict` fails the query, `replace` turns each invalid byte sequence into `?`, and `ignore` drops it. With `strict`, a query that needs only byte lengths (`octet_length`, `strlen`, comparisons with `''`) doesn't read the text and doesn't check it. |
| `allow_empty` | `BOOLEAN` | `false` | Returns no rows for a pattern that matches no file. Without it, the query fails with `No files found that match the pattern`. |

The columns `filename`, `file_row_number` and `file_index` can also be selected by name without these options. `file_index` is the position of the file among the files read, counted from 0.

SereneDB reads Parquet files written with any of the codecs in [Write options](#tips-for-writing-parquet-files). It also reads the older `LZ4` codec, both in Hadoop's framing and as a plain LZ4 block. Files compressed with LZO are not supported.

<a id="using-the-schema-parameter"></a>

### Choose the columns with `schema`

The `schema` parameter maps columns of the file to the columns the query gets, each with a name, a type and a default value. The keys of the map are field ids, which a writer such as `COPY` with `FIELD_IDS` stores in the file:

<SqlLogicTest id="data/formats/parquet/schema_by_field_id" />

The keys can also be the column names in the file:

<SqlLogicTest id="data/formats/parquet/schema_by_name" />

The result has the columns of the map, in its order. A column of the file that the map leaves out is not read, and a key the file lacks gives its default value. `schema` cannot be combined with `union_by_name` or `hive_partitioning`.

### Filters and row groups {#partial-reading}

SereneDB reads only the columns a query uses, and applies the conditions of the `WHERE` clause while it reads. `EXPLAIN` shows such a condition as a `Column Filter` of the scan:

<SqlLogicTest id="data/formats/parquet/filter_pushdown" />

Before it reads a row group, SereneDB compares the filter with the row group's min/max statistics and skips the row group when no row can match. These statistics work like the [zonemaps](../../analytics/performance/schema-and-indexes.md#zonemaps) of a table, and `COPY ... TO` writes them. Row groups of a file written without them cannot be skipped. Here the file from [Row groups](#selecting-a-row_group_size) has about ten row groups, and only the first can hold `id = 5`. `EXPLAIN ANALYZE` reports how many row groups a query read, as in `Row Groups Scanned: 1 / 10`.

## PostgreSQL types

`COPY ... TO` writes each column as the Parquet type that holds its values:

- An array becomes a list, and a record, a composite type, becomes a struct.
- `numeric` and `money` become decimals.
- `json` and `jsonb` become Parquet JSON columns, which read back as `json`.
- `uuid`, `interval` and `time` keep their types. A `timetz` value is converted to UTC and reads back with the offset `+00`.

A PostgreSQL type that Parquet has no type for is written as its text, the text a cast to `text` gives:

- `inet`, `cidr`, `macaddr` and `macaddr8`
- the range and multirange types
- `bit` and `bit varying`
- the geometric types `point`, `line`, `lseg`, `box`, `path`, `polygon` and `circle`
- `tid`, `pg_lsn` and the `reg*` types such as `regclass` and `regtype`

These types are written as text inside arrays and records too, so a `macaddr[]` column becomes a list of strings. [Arrow](./arrow.md) files hold them the same way.

<SqlLogicTest id="data/formats/parquet/pg_types_write" />

Reading such a file gives text columns. `COPY ... FROM` loads them back into columns of the original types, and converts each value as a cast from text does:

<SqlLogicTest id="data/formats/parquet/pg_types_read_back" />

Text that is not a valid value of the column's type fails the `COPY`. The error names the file and the column and carries the error of that type:

<SqlLogicTest id="data/formats/parquet/pg_types_invalid" />

## Geometry columns

A Parquet file says in one of two ways that a column holds shapes: with Parquet's own geometry and geography types, or with the metadata of [GeoParquet](https://geoparquet.org/) 1.0, 1.1 or 2.0. SereneDB reads the columns of both as [`GEOMETRY`](../../reference/sql/types/geometry.md) and [`GEOGRAPHY`](../../reference/sql/types/geography.md):

<SqlLogicTest id="data/formats/parquet/geometry_columns" />

A file can store its shapes as WKB or in one of GeoParquet's native encodings, `point`, `linestring`, `polygon`, `multipoint`, `multilinestring` and `multipolygon`, which hold the coordinates as numbers. Files with different versions and encodings can be read as one table. A column whose metadata has `edges` other than `planar` is a `GEOGRAPHY`. A column whose type doesn't match its encoding fails the query, for example with `Geoparquet column 'g' is not encoded as point, its type is BLOB`.

A condition on the shapes, such as `&&` or `ST_Intersects`, skips the row groups that hold no match. For that a file needs one of these:

- the bounding boxes of Parquet's own types
- coordinates in a native encoding, with min/max statistics
- for a `GEOMETRY` column, bounding boxes in columns of their own that the metadata names as its `covering`

`COPY ... TO` writes shapes as WKB. What the file says about them depends on `GEOPARQUET_VERSION`:

| Version | Described by | Shapes with M coordinates | Shapes inside structs, lists and maps |
| :-- | :-- | :-- | :-- |
| `V1` | GeoParquet 1.0 | no | no |
| `'BOTH'` | GeoParquet 1.0 and Parquet's type | by Parquet's type | by Parquet's type |
| `V2` | GeoParquet 2.0 and Parquet's type | yes | by Parquet's type |
| `NONE` | Parquet's type | yes | yes |

Any program that reads Parquet can open a `V1` file, and sees plain binary columns if it knows nothing of shapes. The other three versions use Parquet's own types, and a program that doesn't know these may refuse the whole file.

Shapes that a file doesn't describe read back as `BLOB` values with WKB, which [`ST_GeomFromWKB`](../../reference/sql/functions/geometry.md) turns into geometries.

With the [setting](../../reference/settings.md) `enable_geoparquet_conversion` off, GeoParquet metadata is neither read nor written: a column of a GeoParquet file has the type Parquet gives it, `BLOB` for WKB and structs and lists for a native encoding.

<a id="encryption"></a>

## Metadata and encryption

[Parquet Metadata](./parquet-metadata-and-encryption.md) covers the functions that read a file's schema, row groups, statistics and key-value metadata. [Parquet Encryption](./parquet-metadata-and-encryption.md) covers writing and reading encrypted files. The Parquet project's [implementation status](https://parquet.apache.org/docs/file-format/implementationstatus/) page lists the features of the format.

## FAQ

### Is a Parquet file human-readable?

No. Parquet stores data in binary, compressed column chunks with a footer that describes the schema and statistics. To look at the rows, read the file with a tool that understands the format, such as a `SELECT` in SereneDB, or convert it to CSV.

### How do I open a Parquet file in Excel?

Convert the file to CSV first, then open the CSV in Excel. In SereneDB that is one statement: `COPY (SELECT * FROM 'file.parquet') TO 'file.csv' (HEADER)`, as shown in [Convert it to CSV](#convert-it-to-csv).

### Can I convert a Parquet file to CSV?

Yes. `COPY (SELECT … FROM 'file.parquet') TO 'file.csv' (HEADER)` writes any query result to CSV, so you can choose the columns and filter the rows during the conversion. [CSV Export](./csv.md) lists the CSV options.

### Is Parquet faster to read than CSV?

For queries that use some of the columns or filter on a column, usually yes. A Parquet reader fetches only the columns a query needs and can skip row groups by their min/max statistics, while a CSV file has to be parsed in full. [File Formats](../../analytics/performance/file-formats.md) has more detail.

### Do I need Spark to read a Parquet file?

No. A single SQL query in SereneDB reads a Parquet file on disk, in S3 or over HTTPS, from `psql` or any Postgres driver.

<a id="related-pages"></a>

## See also

- [Parquet Metadata](./parquet-metadata-and-encryption.md)
- [Parquet Encryption](./parquet-metadata-and-encryption.md)
- [`COPY`](../../reference/sql/statements/copy.md)
- [Multiple Files](../many-files.md)
- [S3 Parquet Import](../object-storage/index.md)
- [Indexing External Data](../../search/files-and-data-lakes.md)
