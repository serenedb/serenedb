---
title: Reading and Writing CSV Files
sidebar_label: Overview
description: Read CSV files with automatic dialect and type detection or explicit read_csv parameters, load them into tables, and write query results to CSV with COPY.
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";
import useBaseUrl from "@docusaurus/useBaseUrl";

## Examples

The following examples use the <a href={useBaseUrl("/files/docs/flights.csv")} download>`flights.csv`</a> file.

Read a CSV file from disk, auto-infer options:

<SqlLogicTest id="data_import_and_export/csv/overview/example_001" />

Use the `read_csv` function with custom options:

<SqlLogicTest id="data_import_and_export/csv/overview/example_002" />

Read a CSV from stdin, auto-infer options:

```batch
cat flights.csv | serenedb shell -c "SELECT * FROM read_csv('/dev/stdin')"
```

Read a CSV file into a table:

<SqlLogicTest id="data_import_and_export/csv/overview/example_003" />

Alternatively, create a table without specifying the schema manually using a [`CREATE TABLE ... AS SELECT` statement](../../reference/sql/statements/create-table.md#create-table--as-select-ctas):

<SqlLogicTest id="data_import_and_export/csv/overview/example_004" />

We can use the [`FROM`-first syntax](../../reference/sql/select/joins.md#from-first-syntax) to omit `SELECT *`.

<SqlLogicTest id="data_import_and_export/csv/overview/example_005" />

## CSV Loading

CSV loading, i.e., importing CSV files to the database, is a very common, and yet surprisingly tricky, task. While CSVs seem simple on the surface, there are a lot of inconsistencies found within CSV files that can make loading them a challenge. CSV files come in many different varieties, are often corrupt, and do not have a schema. The CSV reader needs to cope with all of these different situations.

The SereneDB CSV reader can automatically infer which configuration flags to use by analyzing the CSV file using the CSV sniffer. This will work correctly in most situations, and should be the first option attempted. In rare situations where the CSV reader cannot figure out the correct configuration it is possible to manually configure the CSV reader to correctly parse the CSV file. See the [auto detection page](../../data_import_and_export/csv/auto_detection.md) for more information.

## Parameters

Below are parameters that can be passed to the [`read_csv` function](#csv-functions). Where meaningfully applicable, these parameters can also be passed to the [`COPY` statement](../../reference/sql/statements/copy.md#copy--to).

| Name                                                                           | Description                                                                                                                                                                                                                                                                                                                                                     | Type                     | Default                                        |
| :----------------------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :----------------------- | :--------------------------------------------- |
| `all_varchar`                                                                  | Skip type detection and assume all columns are of type `VARCHAR`. This option is only supported by the `read_csv` function.                                                                                                                                                                                                                                     | `BOOL`                   | `false`                                        |
| `allow_quoted_nulls`                                                           | Allow the conversion of quoted values to `NULL` values. `COPY ... FROM` into a table defaults it to `false`, as PostgreSQL does: a quoted empty field (`""`) loads as an empty string, an unquoted empty field as `NULL`.                                                                                                                                                                                                                                                                                  | `BOOL`                   | `true`                                         |
| `auto_detect`                                                                  | [Auto detect CSV parameters](../../data_import_and_export/csv/auto_detection.md).                                                                                                                                                                                                                                                                               | `BOOL`                   | `true`                                         |
| `auto_type_candidates`                                                         | Types that the sniffer uses when detecting column types. The `VARCHAR` type is always included as a fallback option. See [example](#auto_type_candidates-details).                                                                                                                                                                                              | `TYPE[]`                 | [default types](#auto_type_candidates-details) |
| `buffer_size`                                                                  | Size of the buffers used to read files, in bytes. Must be large enough to hold four lines and can significantly impact performance.                                                                                                                                                                                                                             | `BIGINT`                 | `16 * max_line_size`                           |
| `columns`                                                                      | Column names and types, as a struct (e.g., `{'col1': 'INTEGER', 'col2': 'VARCHAR'}`). Using this option disables auto detection of the schema.                                                                                                                                                                                                                  | `STRUCT`                 | (empty)                                        |
| `comment`                                                                      | Character used to initiate comments. Lines starting with a comment character (optionally preceded by space characters) are completely ignored; other lines containing a comment character are parsed only up to that point. It cannot be a line break.                                                                                                                                     | `VARCHAR`                | (empty)                                        |
| `compression`                                                                  | Method used to compress CSV files. By default this is detected automatically from the file extension (e.g., `t.csv.gz` will use gzip, `t.csv` will use `none`). Options are `none`, `gzip`, `zstd`.                                                                                                                                                             | `VARCHAR`                | `auto`                                         |
| `dateformat`                                                                   | [Date format](../../reference/sql/functions/date-formatting.md) used when parsing and writing dates.                                                                                                                                                                                                                                                                           | `VARCHAR`                | (empty)                                        |
| `date_format`                                                                  | Alias for `dateformat`; only available in the `COPY` statement.                                                                                                                                                                                                                                                                                                 | `VARCHAR`                | (empty)                                        |
| `decimal_separator`                                                            | Decimal separator for numbers.                                                                                                                                                                                                                                                                                                                                  | `VARCHAR`                | `.`                                            |
| `delim`                                                                        | Delimiter character used to separate columns within each line, e.g., `,` `;` `\t`. The delimiter character can be up to 4 bytes, e.g., 🌊, and cannot contain a line break. Alias for `sep`.                                                                                                                                                                                                     | `VARCHAR`                | `,`                                            |
| `delimiter`                                                                    | Alias for `delim`; only available in the `COPY` statement.                                                                                                                                                                                                                                                                                                      | `VARCHAR`                | `,`                                            |
| `escape`                                                                       | String used to escape the `quote` character within quoted values. It cannot be a line break.                                                                                                                                                                                                                                                                                               | `VARCHAR`                | `"`                                            |
| `escape_sequences` | Decode the backslash sequences of PostgreSQL's text format in unquoted values: `\b`, `\f`, `\n`, `\r`, `\t`, `\v`, octal `\ooo`, hex `\xhh`; a backslash before any other character stands for that character. Requires `quote = ''`, `escape = '\'`, a single-byte `delim` and at most one `nullstr`; `nullstr = '\N'` is allowed with it. See [PostgreSQL Text and CSV Files](#postgresql-text-and-csv-files). | `BOOL` | `false` |
| `encoding`                                                                     | Encoding used by the CSV file. Options are `utf-8`, `utf-16`, `latin-1`. Not available in the `COPY` statement (which always uses `utf-8`).                                                                                                                                                                                                                     | `VARCHAR`                | `utf-8`                                        |
| `utf8_validation` | What a text value that is not valid UTF-8 does: `strict` fails the read, `replace` writes `?` in place of each invalid byte sequence, `ignore` drops the invalid bytes. | `VARCHAR` | `strict` |
| `file_row_number`                                                              | Add a `file_row_number` column with the byte offset of the first byte of each row in its file. See [Row Positions](#row-positions).                                                                                                                                                                                                                              | `BOOL`                   | `false`                                        |
| `filename`                                                                     | Add path of the containing file to each row, as a string column named `filename`. Relative or absolute paths are returned depending on the path or glob pattern provided to `read_csv`, not just filenames. `filename` column is added automatically as a virtual column and this option is only kept for compatibility reasons.                                | `BOOL`                   | `false`                                        |
| `force_not_null`                                                               | Do not match values in the specified columns against the `NULL` string. In the default case where the `NULL` string is empty, this means that empty values are read as zero-length strings instead of `NULL`s.                                                                                                                                                  | `VARCHAR[]`              | `[]`                                           |
| `force_null` | Read a quoted value equal to the `NULL` string as `NULL` in the specified columns, even when `allow_quoted_nulls` is `false`. | `VARCHAR[]` | `[]` |
| `header`                                                                       | First line of each file contains the column names.                                                                                                                                                                                                                                                                                                              | `BOOL`                   | `false`                                        |
| `hive_partitioning`                                                            | Interpret the path as a [Hive partitioned path](../../data_import_and_export/partitioning/hive_partitioning.md).                                                                                                                                                                                                                                                | `BOOL`                   | (auto-detected)                                |
| `ignore_errors`                                                                | Ignore any parsing errors encountered.                                                                                                                                                                                                                                                                                                                          | `BOOL`                   | `false`                                        |
| `max_line_size` or `maximum_line_size`. Not available in the `COPY` statement. | Maximum line size, in bytes. Whatever its value, a row longer than 1.5 GiB (1610612736 bytes) fails the read, even with `ignore_errors`.                                                                                                                                                                                                                                                                                                                                    | `BIGINT`                 | 2000000                                        |
| `names` or `column_names`                                                      | Column names, as a list. See [example](../../data_import_and_export/csv/tips.md#provide-names-if-the-file-does-not-contain-a-header).                                                                                                                                                                                                                           | `VARCHAR[]`              | (empty)                                        |
| `new_line`                                                                     | New line character(s). Options are `'\r'`,`'\n'`, or `'\r\n'`. The CSV parser only distinguishes between single-character and double-character line delimiters. Therefore, it does not differentiate between `'\r'` and `'\n'`.                                                                                                                                 | `VARCHAR`                | (empty)                                        |
| `normalize_names`                                                              | Normalize column names. This removes any non-alphanumeric characters from them. Column names that are reserved SQL keywords are prefixed with an underscore character (`_`).                                                                                                                                                                                    | `BOOL`                   | `false`                                        |
| `null_padding`                                                                 | Pad the remaining columns on the right with `NULL` values when a line lacks columns.                                                                                                                                                                                                                                                                            | `BOOL`                   | `false`                                        |
| `nullstr` or `null`                                                            | Strings that represent a `NULL` value.                                                                                                                                                                                                                                                                                                                          | `VARCHAR` or `VARCHAR[]` | (empty)                                        |
| `parallel`                                                                     | Read a file with several threads where possible. The rows are the same as with `false`, which reads it with one thread. See [Parallel Reading](#parallel-reading).                                                                                                                                                                                              | `BOOL`                   | `true`                                         |
| `quote`                                                                        | String used to quote values. It cannot be a line break.                                                                                                                                                                                                                                                                                                                                    | `VARCHAR`                | `"`                                            |
| `rendering`                                                                    | The text form the values are read in: `duckdb` with DuckDB's casts from `VARCHAR`, `postgres` with PostgreSQL's input functions (an array is `{1,2}`, a boolean may be `t` or `on`). Type detection is the same for both.                                                                                                                                                                    | `VARCHAR`                | `duckdb`                                       |
| `rejects_scan`                                                                 | Name of the [temporary table where information on faulty scans is stored](../../data_import_and_export/csv/reading_faulty_csv_files.md#reject-scans).                                                                                                                                                                                                           | `VARCHAR`                | `reject_scans`                                 |
| `rejects_table`                                                                | Name of the [temporary table where information on faulty lines is stored](../../data_import_and_export/csv/reading_faulty_csv_files.md#reject-errors).                                                                                                                                                                                                          | `VARCHAR`                | `reject_errors`                                |
| `rejects_limit`                                                                | Upper limit on the number of faulty lines per file that are recorded in the rejects table. Setting this to `0` means that no limit is applied.                                                                                                                                                                                                                  | `BIGINT`                 | `0`                                            |
| `sample_size`                                                                  | Number of sample lines for [auto detection of parameters](../../data_import_and_export/csv/auto_detection.md).                                                                                                                                                                                                                                                  | `BIGINT`                 | 20480                                          |
| `sep`                                                                          | Delimiter character used to separate columns within each line, e.g., `,` `;` `\t`. The delimiter character can be up to 4 bytes, e.g., 🌊, and cannot contain a line break. Alias for `delim`.                                                                                                                                                                                                   | `VARCHAR`                | `,`                                            |
| `skip`                                                                         | Number of lines to skip at the start of each file.                                                                                                                                                                                                                                                                                                              | `BIGINT`                 | 0                                              |
| `store_rejects`                                                                | Skip any lines with errors and store them in the rejects table.                                                                                                                                                                                                                                                                                                 | `BOOL`                   | `false`                                        |
| `strict_mode`                                                                  | Enforces the strictness level of the CSV Reader. When set to `true`, the parser will throw an error upon encountering any issues. When set to `false`, the parser will attempt to read structurally incorrect files. It is important to note that reading structurally incorrect files can cause ambiguity; therefore, this option should be used with caution. | `BOOL`                   | `true`                                         |
| `thousands`                                                                    | Character used to identify thousands separators in numeric values. It must be a single character and different from the `decimal_separator` option.                                                                                                                                                                                                             | `VARCHAR`                | (empty)                                        |
| `timestampformat`                                                              | [Timestamp format](../../reference/sql/functions/date-formatting.md) used when parsing and writing timestamps.                                                                                                                                                                                                                                                                 | `VARCHAR`                | (empty)                                        |
| `timestamp_format`                                                             | Alias for `timestampformat`; only available in the `COPY` statement.                                                                                                                                                                                                                                                                                            | `VARCHAR`                | (empty)                                        |
| `types` or `dtypes` or `column_types`                                          | Column types, as either a list (by position) or a struct (by name). See [example](../../data_import_and_export/csv/tips.md#override-the-types-of-specific-columns).                                                                                                                                                                                             | `VARCHAR[]` or `STRUCT`  | (empty)                                        |
| `union_by_name`                                                                | Align columns from different files [by column name](../../data_import_and_export/multiple_files/combining_schemas.md#union-by-name) instead of position. Using this option increases memory consumption.                                                                                                                                                        | `BOOL`                   | `false`                                        |

<DocCallout type="tip">

SereneDB's CSV reader supports `UTF-8` (default), `UTF-16` and `Latin-1` encodings.
For other encodings, convert them e.g. using the [`iconv` command-line tool](https://linux.die.net/man/1/iconv):

```batch
iconv -f ISO-8859-2 -t UTF-8 input.csv > input-utf-8.csv
```

</DocCallout>

### `auto_type_candidates` Details

The `auto_type_candidates` option lets you specify the data types that should be considered by the CSV reader for [column data type detection](../../data_import_and_export/csv/auto_detection.md#type-detection).
Usage example:

<SqlLogicTest id="data_import_and_export/csv/overview/example_006" />

The default value for the `auto_type_candidates` option is `['NULL', 'BOOLEAN', 'BIGINT', 'DOUBLE', 'TIME', 'DATE', 'TIMESTAMP', 'VARCHAR']`.

## PostgreSQL Text and CSV Files

`read_csv` reads files in PostgreSQL's text and CSV formats, such as files written by `COPY ... TO` in those formats, with these parameters:

| Parameter | CSV (auto detected) | PostgreSQL CSV | PostgreSQL text |
| :-- | :-- | :-- | :-- |
| `delim` | detected | `','` | `E'\t'` |
| `quote` | detected | `'"'` | `''` |
| `escape` | detected | `'"'` | `'\'` |
| `escape_sequences` | `false` | `false` | `true` |
| `nullstr` | `''` | `''` | `'\N'` |
| `allow_quoted_nulls` | `true` | `false` | (no quoting) |
| `force_null`, `force_not_null` | | as needed | |
| `header`, `columns` | detected | as the file needs | as the file needs |

A PostgreSQL text file:

<SqlLogicTest id="data_import_and_export/csv/overview/example_015" />

A PostgreSQL CSV file where a quoted empty value in `note` reads as `NULL`:

<SqlLogicTest id="data_import_and_export/csv/overview/example_016" />

The end-of-data line `\.`, `DEFAULT` and `HEADER MATCH` belong to `COPY ... FROM` and are not `read_csv` parameters.

## CSV Functions

The `read_csv` automatically attempts to figure out the correct configuration of the CSV reader using the CSV sniffer. It also automatically deduces types of columns. If the CSV file has a header, it will use the names found in that header to name the columns. Otherwise, the columns will be named `column0, column1, column2, ...`. An example with the <a href={useBaseUrl("/files/docs/flights.csv")} download>`flights.csv`</a> file:

<SqlLogicTest id="data_import_and_export/csv/overview/example_007" />

The path can either be a relative path (relative to the current working directory) or an absolute path.

We can use `read_csv` to create a persistent table as well:

<SqlLogicTest id="data_import_and_export/csv/overview/example_008" />

<SqlLogicTest id="data_import_and_export/csv/overview/example_009" />

If we set `delim` / `sep`, `quote`, `escape`, or `header` explicitly, we can bypass the automatic detection of this particular parameter:

<SqlLogicTest id="data_import_and_export/csv/overview/example_010" />

Multiple files can be read at once by providing a glob or a list of files. Refer to the [multiple files section](../../data_import_and_export/multiple_files/overview.md) for more information.

## Filters While Reading

`read_csv` applies the filters of a query's `WHERE` clause while it reads the file, so the other columns of a row are converted only when the row passes. `EXPLAIN` shows such a filter as a `Column Filter` of the `READ_CSV` scan. With this `prices.csv`:

```csv
name,price
apple,50
banana,150
cherry,250
```

<SqlLogicTest id="data_import_and_export/csv/overview/example_013" />

A value that does not fit its column type therefore causes no error when the filter removes its row, unless the filter uses its column, see [Faulty Values in Filtered Rows](../../data_import_and_export/csv/reading_faulty_csv_files.md#faulty-values-in-filtered-rows). With `store_rejects`, every value is converted and every faulty value is recorded.

## Row Positions

`file_row_number = true` adds a `file_row_number` column with the byte offset of the first byte of each row in its file. A row has the same offset however many threads read the file and whichever rows a filter keeps. With this `rows.csv`:

```csv
id,name
1,alpha
2,beta
3,gamma
```

<SqlLogicTest id="data_import_and_export/csv/overview/example_014" />

## Parallel Reading

`read_csv` splits a file between several threads, compressed files and pipes included. The result holds the same rows as with `parallel = false`, which reads the file with one thread, for every dialect: quoted values that span lines, escapes, comments, multi-byte delimiters and `null_padding` included.

## Writing Using the `COPY` Statement

The [`COPY` statement](../../reference/sql/statements/copy.md#copy--to) can be used to load data from a CSV file into a table. This statement has the same syntax as the one used in PostgreSQL. To load the data using the `COPY` statement, we must first create a table with the correct schema (which matches the order of the columns in the CSV file and uses types that fit the values in the CSV file). `COPY` detects the CSV's configuration options automatically, unless the statement names the format with `FORMAT csv`: then it reads the CSV dialect of PostgreSQL, see [`COPY ... FROM`](../../reference/sql/statements/copy.md#copy--from).

<SqlLogicTest id="data_import_and_export/csv/overview/example_011" />

If we want to manually specify the CSV format, we can do so using the configuration options of `COPY`.

<SqlLogicTest id="data_import_and_export/csv/overview/example_012" />

## Reading Faulty CSV Files

SereneDB supports reading erroneous CSV files. For details, see the [Reading Faulty CSV Files page](../../data_import_and_export/csv/reading_faulty_csv_files.md).

## Order Preservation

The CSV reader respects the `preserve_insertion_order` [setting](../../reference/settings.md#query-execution-and-the-optimizer) to [preserve insertion order](../../compatibility/order_preservation.md). When `true`, the order of the rows in the result set returned by the CSV reader is the same as the order of the corresponding lines read from the file(s). When `false`, the default, there is no guarantee that the order is preserved.

## Writing CSV Files

SereneDB can write CSV files using the [`COPY ... TO` statement](../../reference/sql/statements/copy.md#copy--to).
