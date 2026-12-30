---
redirect_from:
    - /docs/cookbook/file_formats/csv_export
    - /docs/cookbook/file_formats/csv_import
    - /docs/data_import_and_export/csv/overview
    - /docs/data_import_and_export/csv/tips
    - /docs/guides/file_formats/csv_export
    - /docs/guides/import/csv_export
    - /docs/preview/guides/file_formats/csv_export
    - /docs/stable/guides/file_formats/csv_export
    - /docs/guides/file_formats/csv_import
    - /docs/guides/import/csv_import
    - /docs/preview/guides/file_formats/csv_import
    - /docs/stable/guides/file_formats/csv_import
title: "Read and write CSV files with SQL"
sidebar_label: CSV
description: "Query CSV files with read_csv, load them into tables with COPY or CREATE TABLE AS, write results as CSV, and fix headers, names and types."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";
import useBaseUrl from "@docusaurus/useBaseUrl";

SereneDB queries CSV files in place, loads them into tables and writes query results as CSV. When it reads a file, it works out the delimiter, the quoting, the header and the column types on its own, and every one of these can be set by hand.

## Examples

These examples use the file <a href={useBaseUrl("/files/docs/flights.csv")} download>`flights.csv`</a>.

Query a file and let SereneDB detect its layout:

<SqlLogicTest id="data/formats/csv/example_read" />

Call `read_csv` and set the options yourself:

<SqlLogicTest id="data/formats/csv/example_read_options" />

Read CSV from standard input in [`serenedb shell`](../../reference/cli/serenedb-shell.md):

```batch
cat flights.csv | serenedb shell -c "SELECT * FROM read_csv('/dev/stdin')"
```

On standard input, `file_compression = 'auto'` recognizes gzip and zstd by their first bytes.

Load a file into a table you created:

<SqlLogicTest id="data/formats/csv/example_copy" />

Create the table from the file, with the column names and types SereneDB detects, using [`CREATE TABLE ... AS SELECT`](../../reference/sql/statements/create-table.md#create-table--as-select-ctas):

<SqlLogicTest id="data/formats/csv/example_ctas" />

The same with the [`FROM`-first syntax](../../reference/sql/select/joins.md#from-first-syntax), which drops `SELECT *`:

<SqlLogicTest id="data/formats/csv/example_ctas_from_first" />

<a id="csv-functions"></a>
<a id="csv-loading"></a>

## Read a CSV file

CSV files have no schema, come in many dialects and are often damaged, so reading them takes some guessing. `read_csv` samples the file and detects its delimiter, quoting, header and column types; the [detection page](csv-detection-and-errors.md) explains how. Detection gets most files right, so start with it and set options only for a file it reads wrongly.

Column names come from the header line when the file has one. Without a header, the columns are named `column0`, `column1`, `column2` and so on.

<SqlLogicTest id="data/formats/csv/read_csv" />

A relative path starts from the server's working directory unless [`file_search_path`](../index.md#relative-paths) is set; an absolute path works as is. Naming the file in `FROM` without `read_csv` reads it the same way, with SereneDB choosing the CSV reader from the `.csv` extension.

To keep the rows, create a table from them:

<SqlLogicTest id="data/formats/csv/read_csv_create_table" />

Options such as `sample_size` go into the same call:

<SqlLogicTest id="data/formats/csv/read_csv_sample_size" />

Setting `delim` (or `sep`), `quote`, `escape` or `header` turns off detection for that one option, and SereneDB detects the rest. [Override the header](#override-the-header) shows `header` set by hand.

A glob pattern or a list of files reads many files in one query; see [Reading Multiple Files](../many-files.md).

<a id="writing-using-the-copy-statement"></a>
<a id="use-copy-when-loading-data-into-a-table"></a>

## Load CSV into a table

Add the rows of a file to an existing table with `INSERT INTO ... SELECT`:

<SqlLogicTest id="data/formats/csv/load_insert_select" />

Or use the [`COPY` statement](../../reference/sql/statements/copy.md#copy--from), which has the PostgreSQL syntax. The table must exist first, with its columns in the order of the file's columns and with types that fit the file's values. `COPY` takes the column types from the table and skips type detection, which makes it faster and avoids wrong guesses. It still detects the dialect, unless the statement says `FORMAT csv`: then it reads the file in PostgreSQL's CSV dialect, as [`COPY ... FROM`](../../reference/sql/statements/copy.md#copy--from) describes.

<SqlLogicTest id="data/formats/csv/load_copy" />

Set the dialect by hand with the options of `COPY`:

<SqlLogicTest id="data/formats/csv/load_copy_options" />

When the table has more columns than the file, match the columns by name with [`INSERT INTO ... BY NAME`](../../reference/sql/statements/insert.md#insert-into--by-name). The table's other columns get their defaults:

<SqlLogicTest id="data/formats/csv/load_insert_by_name" />

The [CSV options of `COPY`](../../reference/sql/statements/copy.md#csv-options) and the [parameters](#parameters) below list everything you can set.

<a id="writing-csv-files"></a>

## Write CSV files

Write a whole table to a CSV file with [`COPY ... TO`](../../reference/sql/statements/copy.md#copy--to):

<SqlLogicTest id="data/formats/csv/write_table" />

Write the result of a query:

<SqlLogicTest id="data/formats/csv/write_query" />

The [CSV options of `COPY`](../../reference/sql/statements/copy.md#csv-options) set the header line, the delimiter and the rest of the output format.

## Fix common problems

The examples in this section read <a href={useBaseUrl("/files/docs/flights.csv")} download>`flights.csv`</a>.

<a id="override-the-header-flag-if-the-header-is-not-correctly-detected"></a>

### Override the header

In a file whose columns all hold text, SereneDB can't tell the header line from the data and may guess wrong. Say whether the file has a header with `header`:

<SqlLogicTest id="data/formats/csv/tip_header" />

<a id="provide-names-if-the-file-does-not-contain-a-header"></a>

### Name the columns of a file without a header

A file without a header gets generated column names. Give your own with `names`. A shorter list names the first columns and leaves the generated names on the rest:

<SqlLogicTest id="data/formats/csv/tip_names" />

<a id="override-the-types-of-specific-columns"></a>

### Set the types of some columns

`types` with a struct of column names and types sets the type of the columns it names, and SereneDB detects the types of the others:

<SqlLogicTest id="data/formats/csv/tip_types" />

<a id="use-union_by_name-when-loading-files-with-different-schemas"></a>

### Read files with different columns

`union_by_name` matches the columns of several files by name. A file that lacks a column gives `NULL` in it:

<SqlLogicTest id="data/formats/csv/tip_union_by_name" />

To load such files into a table that has more columns than they do, use [`INSERT INTO ... BY NAME`](#load-csv-into-a-table).

### Sample size

When a column gets the wrong type, the value that breaks the type may lie beyond the sample SereneDB reads. A larger `sample_size` helps, and `sample_size = -1` reads the whole file before choosing types:

<SqlLogicTest id="data/formats/csv/tip_sample_size" />

## Parameters

`read_csv` takes the parameters below. Where they make sense, the [`COPY` statement](../../reference/sql/statements/copy.md#copy--to) takes them too.

| Name | Description | Type | Default |
| :-- | :-- | :-- | :-- |
| `all_varchar` | Read every column as `VARCHAR` and detect no types. `read_csv` only. | `BOOL` | `false` |
| `allow_quoted_nulls` | Let a quoted value that equals the `NULL` string read as `NULL`. `COPY ... FROM` into a table sets it to `false`, as PostgreSQL does: there a quoted empty field (`""`) loads as an empty string and an unquoted empty field as `NULL`. | `BOOL` | `true` |
| `auto_detect` | Detect the CSV parameters, as the [detection page](csv-detection-and-errors.md) describes. | `BOOL` | `true` |
| `auto_type_candidates` | The types that type detection may choose from. `VARCHAR` is always added as the last resort. See the [details](#auto_type_candidates-details). | `TYPE[]` | [default types](#auto_type_candidates-details) |
| `buffer_size` | Size in bytes of the buffers that hold the file while it is read. It must fit at least four lines, and its value can change read speed a lot. | `BIGINT` | `16 * max_line_size` |
| `columns` | Names and types of all columns as a struct, for example `{'col1': 'INTEGER', 'col2': 'VARCHAR'}`. Setting it turns off schema detection. | `STRUCT` | (empty) |
| `comment` | The character that starts a comment. A line that begins with it, after optional spaces, is skipped; on any other line, the text from it to the line's end is dropped. A line break isn't allowed. | `VARCHAR` | (empty) |
| `file_compression` | With `auto`, decompress a `.gz` or `.zst` file if its signature matches the suffix. `gzip` and `zstd` force a codec. `none` reads the original bytes. | `VARCHAR` | `auto` |
| `compression` | Alias for `file_compression`. If both are given, their values must agree. | `VARCHAR` | `auto` |
| `dateformat` | The [format](../../reference/sql/functions/date-formatting.md) for reading and writing dates. | `VARCHAR` | (empty) |
| `date_format` | Another name for `dateformat`, accepted by `COPY` only. | `VARCHAR` | (empty) |
| `decimal_separator` | The character between the integer and the fraction of a number. | `VARCHAR` | `.` |
| `delim` | The character that separates columns on a line, such as `,`, `;` or `\t`. It may be up to 4 bytes long, such as 🌊, and can't contain a line break. Same as `sep`. | `VARCHAR` | `,` |
| `delimiter` | Another name for `delim`, accepted by `COPY` only. | `VARCHAR` | `,` |
| `escape` | The string that escapes a `quote` character inside a quoted value. A line break isn't allowed. | `VARCHAR` | `"` |
| `escape_sequences` | Decode the backslash sequences of PostgreSQL's text format in unquoted values: `\b`, `\f`, `\n`, `\r`, `\t`, `\v`, octal `\ooo` and hex `\xhh`. A backslash before any other character stands for that character. It requires `quote = ''`, `escape = '\'`, a single-byte `delim` and at most one `nullstr`, which may be `'\N'`. See [PostgreSQL text and CSV files](#postgresql-text-and-csv-files). | `BOOL` | `false` |
| `encoding` | The file's character encoding: `utf-8`, `utf-16` or `latin-1`. `COPY` doesn't take it and always reads `utf-8`. | `VARCHAR` | `utf-8` |
| `utf8_validation` | What happens to a text value that isn't valid UTF-8: `strict` fails the read, `replace` puts `?` in place of each invalid byte sequence, `ignore` drops the invalid bytes. | `VARCHAR` | `strict` |
| `file_row_number` | Add a `file_row_number` column with the byte offset where each row starts in its file. See [Row positions](#row-positions). | `BOOL` | `false` |
| `filename` | Add a `filename` column with the path of each row's file. The path is relative or absolute, as given in the path or glob passed to `read_csv`. The `filename` column is there anyway as a virtual column, so this option is only kept so that older queries still run. | `BOOL` | `false` |
| `force_not_null` | In these columns, never compare values with the `NULL` string. With the default empty `NULL` string, an empty value in them reads as an empty string instead of `NULL`. | `VARCHAR[]` | `[]` |
| `force_null` | In these columns, read a quoted value equal to the `NULL` string as `NULL`, even with `allow_quoted_nulls = false`. | `VARCHAR[]` | `[]` |
| `header` | The first line of each file holds the column names. | `BOOL` | `false` |
| `hive_partitioning` | Read the path as a [Hive-partitioned](../partitioned-files.md) path. | `BOOL` | (auto-detected) |
| `ignore_errors` | Skip lines that fail to parse. | `BOOL` | `false` |
| `max_line_size` or `maximum_line_size` | The longest line allowed, in bytes. A row longer than 1.5 GiB (1610612736 bytes) fails the read whatever the value, even with `ignore_errors`. `COPY` doesn't take it. | `BIGINT` | 2000000 |
| `names` or `column_names` | A list of column names. See [Name the columns](#name-the-columns-of-a-file-without-a-header). | `VARCHAR[]` | (empty) |
| `new_line` | The line break: `'\r'`, `'\n'` or `'\r\n'`. The reader only tells one-character breaks from two-character ones, so `'\r'` and `'\n'` act the same. | `VARCHAR` | (empty) |
| `normalize_names` | Turn the column names into plain identifiers. Letters become lower case and lose their accents, spaces become `_`, and other characters that aren't letters, digits or `_` are dropped; so `Ab C` becomes `ab_c` and `c-d` becomes `cd`. A name that is a reserved SQL keyword gets `_` in front, so `Select` becomes `_select`. | `BOOL` | `false` |
| `null_padding` | Fill the missing columns at the end of a short line with `NULL`. | `BOOL` | `false` |
| `nullstr` or `null` | The string or strings that stand for `NULL`. | `VARCHAR` or `VARCHAR[]` | (empty) |
| `parallel` | Read one file with several threads where possible. The rows are the same as with `false`, which uses one thread. See [Parallel reading](#parallel-reading). | `BOOL` | `true` |
| `quote` | The string that quotes values. A line break isn't allowed. | `VARCHAR` | `"` |
| `rendering` | The text syntax for values. `duckdb` accepts SereneDB's own text forms, such as `[1, 2]` for a list. `postgres` uses PostgreSQL's input syntax, where an array is `{1,2}` and a boolean may be `t` or `on`. Type detection is the same for both. | `VARCHAR` | `duckdb` |
| `rejects_scan` | Name of the temporary table that [describes each scan with faulty lines](csv-detection-and-errors.md#reject-scans). | `VARCHAR` | `reject_scans` |
| `rejects_table` | Name of the temporary table that [lists the faulty lines](csv-detection-and-errors.md#reject-errors). | `VARCHAR` | `reject_errors` |
| `rejects_limit` | The most faulty lines per file to record in the rejects table. `0` records them all. | `BIGINT` | `0` |
| `sample_size` | How many lines to sample for [detection](csv-detection-and-errors.md#sample-size). | `BIGINT` | 20480 |
| `sep` | Same as `delim`. | `VARCHAR` | `,` |
| `skip` | How many lines to skip at the start of each file. | `BIGINT` | 0 |
| `store_rejects` | Skip faulty lines and record them in the rejects tables. | `BOOL` | `false` |
| `strict_mode` | With `true`, any problem in the file fails the read. With `false`, the reader tries to read files that break the CSV structure; such files can be read in more than one way, so check the result. | `BOOL` | `true` |
| `thousands` | The character that groups thousands in numbers. It must be one character and differ from `decimal_separator`. | `VARCHAR` | (empty) |
| `timestampformat` | The [format](../../reference/sql/functions/date-formatting.md) for reading and writing timestamps. | `VARCHAR` | (empty) |
| `timestamp_format` | Another name for `timestampformat`, accepted by `COPY` only. | `VARCHAR` | (empty) |
| `types` or `dtypes` or `column_types` | Column types, as a list matched by position or as a struct matched by name. See [Set the types of some columns](#set-the-types-of-some-columns). | `VARCHAR[]` or `STRUCT` | (empty) |
| `union_by_name` | Match the columns of different files [by name](../many-files.md#union-by-name) instead of by position. It uses more memory. | `BOOL` | `false` |

<DocCallout type="tip">

The CSV reader reads UTF-8, the default, as well as UTF-16 and Latin-1. Convert a file in any other encoding first, for example with the [`iconv` tool](https://linux.die.net/man/1/iconv):

```batch
iconv -f ISO-8859-2 -t UTF-8 input.csv > input-utf-8.csv
```

</DocCallout>

### `auto_type_candidates` details

`auto_type_candidates` limits the types that [type detection](csv-detection-and-errors.md#type-detection) may choose for a column:

<SqlLogicTest id="data/formats/csv/auto_type_candidates" />

By default the candidates are `NULL`, `BOOLEAN`, `TIME`, `DATE`, `TIMESTAMP`, `TIMESTAMPTZ`, `BIGINT`, `DOUBLE` and `VARCHAR`.

## PostgreSQL text and CSV files

`read_csv` reads files in PostgreSQL's text and CSV formats, such as the files `COPY ... TO` writes in those formats. Set these parameters:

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

<SqlLogicTest id="data/formats/csv/postgres_text" />

A PostgreSQL CSV file in which a quoted empty value in `note` reads as `NULL`:

<SqlLogicTest id="data/formats/csv/postgres_csv" />

The end-of-data line `\.`, `DEFAULT` and `HEADER MATCH` are features of `COPY ... FROM`; `read_csv` has no parameters for them.

## Filters while reading

`read_csv` applies the filters of a query's `WHERE` clause as it reads the file, and converts the other columns of a row only when the row passes. `EXPLAIN` shows such a filter as a `Column Filter` of the `READ_CSV` scan. With this `prices.csv`:

```csv
name,price
apple,50
banana,150
cherry,250
```

<SqlLogicTest id="data/formats/csv/filters_while_reading" />

So a value that doesn't fit its column's type raises no error when a filter on another column removes its row; see [Faulty values in filtered rows](csv-detection-and-errors.md#faulty-values-in-filtered-rows). With `store_rejects`, every value is converted and every faulty value is recorded.

## Row positions

`file_row_number = true` adds a `file_row_number` column that holds the byte offset where each row starts in its file. The offset of a row stays the same whatever the number of threads and whichever rows a filter keeps. With this `rows.csv`:

```csv
id,name
1,alpha
2,beta
3,gamma
```

<SqlLogicTest id="data/formats/csv/row_positions" />

## Parallel reading

`read_csv` splits one file among several threads, compressed files and pipes included. The rows are the same as with `parallel = false`, which reads with one thread, for every dialect, including quoted values over several lines, escapes, comments, multi-byte delimiters and `null_padding`.

## Order preservation

The CSV reader follows the `preserve_insertion_order` [setting](../../reference/settings.md#query-execution-and-the-optimizer); see [Insertion order](../../reference/postgresql-compatibility/behavior-differences.md#insertion-order). With `true`, the rows come back in the order of their lines in the files. With `false`, the default, they may come back in any order.

## Reading faulty CSV files

SereneDB can read CSV files that contain errors: it can report them in detail, skip the faulty lines or store them in tables. See [CSV detection and faulty files](csv-detection-and-errors.md#structural-errors).
