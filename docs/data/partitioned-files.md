---
redirect_from:
    - /docs/data_import_and_export/partitioning/hive_partitioning
    - /docs/data_import_and_export/partitioning/partitioned_writes
title: "Hive partitioning: read and write in SQL"
sidebar_label: Partitioned files
description: "Read and write Hive partitioned datasets in folders named key=value, use the folder names as columns, and skip files with filters on them."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<a id="hive-partitioning"></a>

Hive partitioning splits a table into files by the values of one or more columns, and puts the files in folders named `key=value`. All rows in the files under `year=2026` have 2026 in the column `year`, so a query for that year reads only that folder. This tree holds a table of orders, [partitioned](https://en.wikipedia.org/wiki/Partition_%28database%29) by year and month:

```text
orders
├── year=2025
│   ├── month=11
│   │   └── data_0.parquet
│   └── month=12
│       └── data_0.parquet
└── year=2026
    ├── month=1
    │   └── data_0.parquet
    └── month=2
        └── data_0.parquet
```

The columns in the folder names, here `year` and `month`, are the partition keys. Each combination of their values, such as `year=2026/month=1`, is a partition. SereneDB reads the tree as one table and adds a column for each partition key:

<a id="examples"></a>

<SqlLogicTest id="data/partitioned-files/read_glob" />

The layout is named after Apache Hive. Spark and other data tools write it too, and SereneDB reads their folders the same way. [Write a Hive partitioned dataset](#writing-partitioned-files) creates the files used on this page.

## Read a Hive partitioned Parquet dataset

`read_parquet` takes a glob pattern with one `*` for each level of folders, as above, or `**` for any number of levels. It also takes the folder itself, and then reads every `.parquet` file below it:

<SqlLogicTest id="data/partitioned-files/read_folder" />

The result has the columns of the files first and the partition columns after them, in alphabetical order. When the files also hold a column with the name of a key, the value from the folder name replaces the one in the file.

The functions for other formats, such as [`read_csv`](./formats/csv.md) and [`read_json`](formats/json.md), read Hive partitioned folders too. The files can also be in object storage, as in `s3://⟨my-bucket⟩/orders/*/*/*.parquet`; see [S3 and S3-compatible storage](object-storage/index.md). [Read many files at once](many-files.md) covers glob patterns and lists of files.

## Turn partition columns on or off {#auto-detection}

SereneDB looks for `key=value` folder names in the paths of the files. When all paths have the same keys, each key becomes a column. `hive_partitioning = false` reads the files without these columns:

<SqlLogicTest id="data/partitioned-files/hive_partitioning_off" />

When a file lacks one of the keys, the query runs without partition columns. With `hive_partitioning = true` it fails, and the error names two files that differ. Here the second file is outside the folders:

<SqlLogicTest id="data/partitioned-files/mismatch" />

Only the folder names in a path count:

- Each `key=value` folder becomes a column, including the folders above the dataset. Files under `/data/env=prod/orders` get a column `env`.
- A file name adds no column. `/data/orders/year=2025.parquet` has no partition key.

## Skip files with a filter on a partition key {#filter-pushdown}

A condition on a partition key decides which files a query reads. `EXPLAIN` shows the condition under `File Filters` and counts the remaining files under `Scanning Files`:

<SqlLogicTest id="data/partitioned-files/filter_keys" />

This query reads one of the four files:

```text
orders
└── year=2026
    └── month=1
        └── data_0.parquet
```

Any condition that uses only partition keys works, such as `month IN (11, 12)` or `year * 100 + month >= 202512`. The values can also come from a join or a subquery. SereneDB then skips the files while the query runs, and `EXPLAIN ANALYZE` reports how many it read as `Total Files Read`.

A condition on a column inside the files, such as `ordered_on`, opens every file. Add a condition on a partition key to read fewer files:

<SqlLogicTest id="data/partitioned-files/filter_file_column" />

## Types of partition columns {#hive-types}

Folder names are text, so SereneDB chooses the type of a partition column from the values it finds in all paths:

| Type | Every value of the key is |
| --- | --- |
| `BIGINT` | A whole number without leading zeros, such as `month=1` |
| `DATE` | A date, such as `day=2026-03-01` |
| `TIMESTAMP` | A timestamp written with a plain space and colons, such as `at=2026-03-01 10:30:00` |
| `VARCHAR` | Anything else, such as `city=Berlin`, `month=01` or `weight=2.5` |

In this dataset `day` is a `DATE`, and the leading zeros make `warehouse` a `VARCHAR`:

<SqlLogicTest id="data/partitioned-files/types" />

`hive_types` sets the types by key. A key that it leaves out keeps its detected type:

<SqlLogicTest id="data/partitioned-files/hive_types" />

Use it for folders such as `month=01`, and for timestamps in folders that `COPY` writes, where the space and the colons are [percent-encoded](#null-and-special-characters-in-folder-names).

A name in `hive_types` finds its partition key in any letter case, such as `year` for the folder `Year=2025`. A key with exactly this name goes first. A name that isn't a partition key fails the query, and so does a value that doesn't convert to the type:

<SqlLogicTest id="data/partitioned-files/hive_types_errors" />

`hive_types_autocast = false` turns the detection off. Every key that `hive_types` leaves out is then a `VARCHAR`:

<SqlLogicTest id="data/partitioned-files/hive_types_autocast" />

## NULL and special characters in folder names

`COPY` writes some values in a special form, and SereneDB turns them back into the original values when it reads the folders:

| Value | Folder name |
| --- | --- |
| `NULL` | `city=__HIVE_DEFAULT_PARTITION__` |
| Empty text | `city=` |
| The text `NULL`, in any letter case | The first letter is percent-encoded, such as `city=%4EULL` |
| Text with spaces, slashes or other special characters | Percent-encoded, such as `city=New%20York` |
| A `BYTEA` | Printable bytes as characters, the others as `\x` and two digits, percent-encoded: `key=a%5Cx00` for `\x6100` |

<SqlLogicTest id="data/partitioned-files/special_values" />

[`hive_partition_component`](../reference/sql/functions/text.md#hive_partition_componentname-value) returns the folder name for a key and a value in the same form, and [`url_encode`](../reference/sql/functions/text.md#url_encodestring) percent-encodes any text.

<a id="handling-slashes-in-columns"></a>

A slash or another special character in the name of a partition column is percent-encoded in the folder name too. When SereneDB reads the folders back, it decodes the name:

<SqlLogicTest id="data/partitioned-files/column_name_slash" />

<a id="partitioned-writes"></a>

## Write a Hive partitioned dataset {#writing-partitioned-files}

[`COPY ... TO`](../reference/sql/statements/copy.md) writes the folders when `PARTITION_BY` names the partition keys, starting with the outermost folder. The target is the root folder of the dataset. The keys have to be columns of the table or of the query, and `COPY` takes the partition values from the rows. This query computes the year and the month of each order, and `COPY` writes the tree at the top of this page:

<SqlLogicTest id="data/partitioned-files/write" />

`PARTITION_BY` takes only column names. To partition by a computed value, compute it in the query and name its column, as above: an expression in `PARTITION_BY` fails the statement. So does a name that isn't a column:

<SqlLogicTest id="data/partitioned-files/write_missing_column" />

The files leave out the partition columns, because the folder names hold their values. `WRITE_PARTITION_COLUMNS true` writes them into the files too.

`PARTITION_BY` works with the other formats and options of `COPY`. This view adds the two keys to the table, and `COPY` writes it as gzip-compressed CSV files with the extension that `FILE_EXTENSION` sets:

<SqlLogicTest id="data/partitioned-files/write_csv_gzip" />

Each partition folder gets one file, `data_0` with the extension of the format. Options that limit the size of a file, such as `FILE_SIZE_BYTES`, can split a partition into `data_0`, `data_1` and more.

`partitioned_write_max_open_files` limits how many files a partitioned write keeps open at the same time. The default is 100:

<SqlLogicTest id="data/partitioned-files/max_open_files" />

### Choose partition keys

Each partition is a folder with at least one file. Good partition keys are columns that your queries filter by and that have few distinct values, such as a month or a region.

A key with thousands of values leads to thousands of small files. They take more space than a few large files, they make the write slow, and queries over the whole dataset get slower. Aim for at least 100 MB of data in each partition.

### File names {#filename-pattern}

`FILENAME_PATTERN` sets the name of each file, without the extension. `{i}` in the pattern stands for a number that counts the files of a partition from 0:

<SqlLogicTest id="data/partitioned-files/filename_index" />

`{uuid}` stands for a random 128-bit UUID, so every file gets a name of its own, such as `orders_1b4e28ba-2fa1-41d2-883f-0016d3cca427.parquet`:

<SqlLogicTest id="data/partitioned-files/filename_uuid" hideResult />

A pattern with neither placeholder gets the number at its end: `FILENAME_PATTERN 'orders'` writes `orders0.parquet`.

### Write into a folder that holds files {#overwriting}

`COPY` with `PARTITION_BY` fails when the target folder is not empty:

<SqlLogicTest id="data/partitioned-files/write_not_empty" />

Three options allow it. `OVERWRITE` deletes all files in the folder first, on local disk and in object storage. Here only the partitions of 2026 remain:

<SqlLogicTest id="data/partitioned-files/overwrite" />

`OVERWRITE_OR_IGNORE` keeps the files that are there, and a new file replaces a file with the same name. Here the partitions of 2025 are added beside those of 2026:

<SqlLogicTest id="data/partitioned-files/overwrite_or_ignore" />

<a id="appending"></a>

`APPEND` keeps the files that are there and writes each new file under a random UUID name, so no existing file is replaced. A [scheduled job](../analytics/scheduled-jobs.md#archive-old-rows-to-parquet) can archive old rows this way every day. The new rows of January 2026 land beside the old ones:

<SqlLogicTest id="data/partitioned-files/append" />

## Load a Hive partitioned dataset into a table

`CREATE TABLE ... AS` and `INSERT INTO ... BY NAME` load the rows together with the partition columns:

<SqlLogicTest id="data/partitioned-files/load" />

`COPY ... FROM` loads only the columns inside the files and leaves the partition columns out.

## Query a Hive partitioned dataset through a view

A view gives the dataset a name. Each query on the view looks for the files again, so it includes folders that were written after the view was created. Here `APPEND` adds a partition for March 2026:

<SqlLogicTest id="data/partitioned-files/view" />

To search the text in the files, create an [inverted index on the view](../search/views.md).

## See also

- [Read many files at once](many-files.md)
- [Read and write Parquet files](formats/parquet.md)
- [`COPY`](../reference/sql/statements/copy.md)
