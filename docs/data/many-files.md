---
redirect_from:
    - /docs/data_import_and_export/multiple_files/combining_schemas
    - /docs/data_import_and_export/multiple_files/overview
title: Read many files at once
description: "Query many CSV, Parquet or JSON files as one table with glob patterns or lists of paths, combine files whose columns differ, and tag rows with their file."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";
import useBaseUrl from "@docusaurus/useBaseUrl";

<a id="multi-file-reads-and-globs"></a>

SereneDB reads a set of files as one table. Name the files with a glob pattern, with a list of paths, or with a list of glob patterns, wherever a single path would go: in the `FROM` clause or in `read_csv`, `read_parquet` and `read_json`. This works for CSV, Parquet and JSON files alike. [Columns of files with different schemas](#combining-schemas) explains how the columns of the files are combined.

## Glob patterns {#glob-syntax}

A glob pattern matches file names with these wildcards:

| Wildcard | Matches                                                    |
| -------- | ---------------------------------------------------------- |
| `*`      | Any number of characters, including none                   |
| `**`     | Any number of nested folders, including none               |
| `?`      | Exactly one character                                      |
| `[abc]`  | One of the characters in the brackets                      |
| `[a-z]`  | One character from the range in the brackets               |

In object storage, `?` is a wildcard only in a path that also has a `*` or brackets. In any other path it's a part of the file name, because the names of objects can contain it.

<a id="csv"></a>

Every file with the extension `.csv` in the folder `dir`:

<SqlLogicTest id="data/many-files/example_001" />

Every `.csv` file two folder levels below the current one:

<SqlLogicTest id="data/many-files/example_002" />

Every `.csv` file in `dir` and in all of its subfolders, at any depth:

<SqlLogicTest id="data/many-files/example_003" />

<a id="parquet"></a>

The same patterns work for Parquet files, in the `FROM` clause:

<SqlLogicTest id="data/many-files/example_006" />

and in `read_parquet`, here with `**` for files at any depth:

<SqlLogicTest id="data/many-files/example_009" />

`read_parquet` takes an exact file name or a glob pattern in every path it is given:

<SqlLogicTest id="data/many-files/example_011" />

## Lists of files {#list-parameter}

A list of paths reads exactly the files it names, as one table. Two CSV files:

<SqlLogicTest id="data/many-files/example_004" />

Three Parquet files:

<SqlLogicTest id="data/many-files/example_007" />

<a id="list-of-globs"></a>

A list can also hold glob patterns, and then reads every file that matches one of them. All Parquet files in two folders:

<SqlLogicTest id="data/many-files/example_008" />

<a id="examples"></a>

## Columns of files with different schemas {#combining-schemas}

Each file has a schema of its own, and the files of one read don't always agree. SereneDB combines them in one of two ways: by default it takes the columns of the first file, and with `union_by_name = true` it takes the columns of all files.

<a id="union-by-position"></a>

### Default: the columns of the first file

By default, SereneDB reads the schema of the first file and looks up each of its columns in the other files by name. Consider these two files with the same columns:

<a href={useBaseUrl("/files/docs/flights1.csv")} download>`flights1.csv`</a>:

```csv
FlightDate|UniqueCarrier|OriginCityName|DestCityName
1988-01-01|AA|New York, NY|Los Angeles, CA
1988-01-02|AA|New York, NY|Los Angeles, CA
```

<a href={useBaseUrl("/files/docs/flights2.csv")} download>`flights2.csv`</a>:

```csv
FlightDate|UniqueCarrier|OriginCityName|DestCityName
1988-01-03|AA|New York, NY|Los Angeles, CA
```

Reading both returns the rows of the two files one after the other, as [`UNION ALL`](../reference/sql/select/set-operations.md#union-all-bag-semantics) would:

<SqlLogicTest id="data/many-files/schemas_same" />

The columns of the other files are matched by name, [in any letter case](../reference/sql/identifiers-and-keywords.md#columns-in-queries), so their order in each file doesn't matter:

<SqlLogicTest id="data/many-files/schemas_column_order" />

A column that only a later file has is left out of the result. Here the second file also has a `Distance` column:

<SqlLogicTest id="data/many-files/schemas_extra_column" />

A later file that lacks a column of the first file fails the query. The error names both files and the missing column.

### Combine by name with union_by_name {#union-by-name}

When files have different columns, for example because a column was added or renamed at some point, `union_by_name = true` reads the columns of all files. The result has every column that appears in any file, and a row from a file without a column gets `NULL` in it. In these two files, `flights4.csv` has a `UniqueCarrier` column that `flights3.csv` lacks:

<a href={useBaseUrl("/files/docs/flights3.csv")} download>`flights3.csv`</a>:

```csv
FlightDate|OriginCityName|DestCityName
1988-01-01|New York, NY|Los Angeles, CA
1988-01-02|New York, NY|Los Angeles, CA
```

<a href={useBaseUrl("/files/docs/flights4.csv")} download>`flights4.csv`</a>:

```csv
FlightDate|UniqueCarrier|OriginCityName|DestCityName
1988-01-03|AA|New York, NY|Los Angeles, CA
```

With `flights4.csv` first and without `union_by_name`, the query fails, because `flights3.csv` has no `UniqueCarrier`:

<SqlLogicTest id="data/many-files/schemas_missing_column" />

With `union_by_name = true`, the rows of `flights3.csv` get `NULL` in `UniqueCarrier`:

<SqlLogicTest id="data/many-files/union_by_name" />

This matches [`UNION ALL BY NAME`](../reference/sql/select/set-operations.md#union-all-by-name).

<DocCallout type="tip">
`union_by_name` uses more memory than the default.
</DocCallout>

## Filename

`filename = true` adds a column `filename` with the path of the file each row came from. It combines with the other options, here `union_by_name`:

<SqlLogicTest id="data/many-files/example_005" />

`filename` also takes a string, which becomes the name of the added column. Use it when the files already have a column named `filename`:

<SqlLogicTest id="data/many-files/filename_column_name" />

With `filename = 'source_file'`, a filter on `filename` tests the value stored in each row. A filter on `source_file` tests the path.

## Glob function to find filenames

The `glob` table function lists the files that match a pattern, without reading them. It takes one argument, a path that may contain wildcards or a list of such paths, and returns one row per file:

<SqlLogicTest id="data/many-files/example_014" />

## See also

- [Partitioned files](partitioned-files.md): read folders named `key=value` and use the names as columns.
- [Read and write Parquet files](formats/parquet.md)
