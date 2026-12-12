---
title: "Hive partitioning: what it is and how to query it in SQL"
sidebar_label: Hive Partitioning
description: "Hive partitioning stores a table as files in folders named key=value, such as year=2026/month=1. Read the folder names as columns in SQL and skip files by key."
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

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/read_glob" />

The layout is named after Apache Hive. Spark and other data tools write it too, and SereneDB reads their folders the same way. [Write a Hive partitioned dataset](#writing-partitioned-files) creates the files used on this page.

## Read a Hive partitioned Parquet dataset

`read_parquet` takes a glob pattern with one `*` for each level of folders, as above, or `**` for any number of levels. It also takes the folder itself, and then reads every `.parquet` file below it:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/read_folder" />

The result has the columns of the files first and the partition columns after them, in alphabetical order. When the files also hold a column with the name of a key, the value from the folder name replaces the one in the file.

The functions for other formats, such as [`read_csv`](../csv/overview.md) and [`read_json`](../../data/formats/json.md), read Hive partitioned folders too. The files can also be in object storage, as in `s3://⟨my-bucket⟩/orders/*/*/*.parquet`; see [S3 and S3-compatible storage](../../data/object-storage/index.md).

## Turn partition columns on or off {#auto-detection}

SereneDB looks for `key=value` folder names in the paths of the files. When all paths have the same keys, each key becomes a column. `hive_partitioning = false` reads the files without these columns:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/hive_partitioning_off" />

When a file lacks one of the keys, the query runs without partition columns. With `hive_partitioning = true` it fails, and the error names two files that differ. Here the second file is outside the folders:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/mismatch" />

Only the folder names in a path count:

- Each `key=value` folder becomes a column, including the folders above the dataset. Files under `/data/env=prod/orders` get a column `env`.
- A file name adds no column. `/data/orders/year=2025.parquet` has no partition key.

## Skip files with a filter on a partition key {#filter-pushdown}

A condition on a partition key decides which files a query reads. `EXPLAIN` shows the condition under `File Filters` and counts the remaining files under `Scanning Files`:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/filter_keys" />

This query reads one of the four files:

```text
orders
└── year=2026
    └── month=1
        └── data_0.parquet
```

Any condition that uses only partition keys works, such as `month IN (11, 12)` or `year * 100 + month >= 202512`. The values can also come from a join or a subquery. SereneDB then skips the files while the query runs, and `EXPLAIN ANALYZE` reports how many it read as `Total Files Read`.

A condition on a column inside the files, such as `ordered_on`, opens every file. Add a condition on a partition key to read fewer files:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/filter_file_column" />

## Types of partition columns {#hive-types}

Folder names are text, so SereneDB chooses the type of a partition column from the values it finds in all paths:

| Type | Every value of the key is |
| --- | --- |
| `BIGINT` | A whole number without leading zeros, such as `month=1` |
| `DATE` | A date, such as `day=2026-03-01` |
| `TIMESTAMP` | A timestamp written with a plain space and colons, such as `at=2026-03-01 10:30:00` |
| `VARCHAR` | Anything else, such as `city=Berlin`, `month=01` or `weight=2.5` |

In this dataset `day` is a `DATE`, and the leading zeros make `warehouse` a `VARCHAR`:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/types" />

`hive_types` sets the types by key. A key that it leaves out keeps its detected type:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/hive_types" />

Use it for folders such as `month=01`, and for timestamps in folders that `COPY` writes, where the space and the colons are [percent-encoded](#null-and-special-characters-in-folder-names).

The names in `hive_types` must match the folder names, including their letter case. A name that isn't a partition key fails the query, and so does a value that doesn't convert to the type:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/hive_types_errors" />

`hive_types_autocast = false` turns the detection off. Every key that `hive_types` leaves out is then a `VARCHAR`:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/hive_types_autocast" />

## NULL and special characters in folder names

`COPY` writes some values in a special form, and SereneDB turns them back into the original values when it reads the folders:

| Value | Folder name |
| --- | --- |
| `NULL` | `city=__HIVE_DEFAULT_PARTITION__` |
| Empty text | `city=` |
| Text with spaces, slashes or other special characters | Percent-encoded, such as `city=New%20York` |

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/special_values" />

## Write a Hive partitioned dataset {#writing-partitioned-files}

`COPY ... TO` writes the folders when `PARTITION_BY` names the partition keys, starting with the outermost folder. The keys have to be columns of the table or of the query. This query computes the year and the month of each order, and `COPY` writes the tree at the top of this page:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/write" />

`PARTITION_BY` takes only column names. A name that isn't a column fails the statement:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/write_missing_column" />

The files leave out the partition columns, because the folder names hold their values. `WRITE_PARTITION_COLUMNS true` writes them into the files too.

[Partitioned Writes](./partitioned_writes.md) covers file names, overwriting and appending.

### Choose partition keys

Each partition is a folder with at least one file. Good partition keys are columns that your queries filter by and that have few distinct values, such as a month or a region.

A key with thousands of values leads to thousands of small files. They take more space than a few large files, and queries over the whole dataset get slower. [Partitioned Writes](./partitioned_writes.md#partitioned-writes) says how large a partition should be.

## Load a Hive partitioned dataset into a table

`CREATE TABLE ... AS` and `INSERT INTO ... BY NAME` load the rows together with the partition columns:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/load" />

`COPY ... FROM` loads only the columns inside the files and leaves the partition columns out.

## Query a Hive partitioned dataset through a view

A view gives the dataset a name. Each query on the view looks for the files again, so it includes folders that were written after the view was created:

<SqlLogicTest id="data_import_and_export/partitioning/hive_partitioning/view" />

To search the text in the files, create an [inverted index on the view](../../sql/indexes/inverted/views.md).

## See also

- [Partitioned Writes](./partitioned_writes.md)
- [Reading Multiple Files](../multiple_files/overview.md)
- [Read and write Parquet files](../../data/formats/parquet.md)
- [`COPY`](../../reference/sql/statements/copy.md)
