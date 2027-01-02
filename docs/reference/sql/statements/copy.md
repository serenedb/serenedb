---
redirect_from:
    - /docs/sql/statements/copy
title: "COPY: load and export CSV, Parquet, JSON"
sidebar_label: COPY
description: "Load CSV, Parquet or JSON files into a table with COPY FROM, and write tables or query results to files with COPY TO. Stream rows over STDIN and STDOUT."
split: headings
sidebar_position: 9
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './copy.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

## Examples

Read a CSV file into the `lineitem` table, using auto-detected CSV options:

<SqlLogicTest id="reference/sql/statements/copy/example_001" />

Read a CSV file into the `lineitem` table, using manually specified CSV options:

<SqlLogicTest id="reference/sql/statements/copy/example_002" />

Read a Parquet file into the `lineitem` table:

<SqlLogicTest id="reference/sql/statements/copy/example_003" />

Read a JSON file into the `lineitem` table, using auto-detected options:

<SqlLogicTest id="reference/sql/statements/copy/example_004" />

Read a CSV file into the `lineitem` table, naming the file in double quotes. SereneDB accepts a double-quoted file name in `COPY`; PostgreSQL reads it as an identifier and needs single quotes, so use those in scripts that also run on PostgreSQL:

<SqlLogicTest id="reference/sql/statements/copy/example_005" />

Write a table to a CSV file:

<SqlLogicTest id="reference/sql/statements/copy/example_007" />

Write a table to a CSV file, using double quotes:

<SqlLogicTest id="reference/sql/statements/copy/example_008" />

Write the result of a query to a Parquet file:

<SqlLogicTest id="reference/sql/statements/copy/example_010" />

Copy the entire content of database `db1` to database `db2`:

<SqlLogicTest id="reference/sql/statements/copy/example_011" />

Copy only the schema (catalog elements) but not any data:

<SqlLogicTest id="sql/statements/copy/database_schema_only/example_012" />

## Overview

`COPY` moves data between SereneDB and external files. `COPY ... FROM` imports data into SereneDB from an external file. `COPY ... TO` writes data from SereneDB to an external file. The `COPY` command reads and writes the `text`, `csv` and `binary` formats of PostgreSQL, JSON, Parquet, [Avro](../../../data/formats/avro.md), and [Arrow IPC](../../../data/formats/arrow.md) files (`arrow`) and streams (`arrows`), and writes `BLOB` files. Over the PostgreSQL wire protocol, `COPY` also exchanges the data with the client: see [`STDIN` and `STDOUT`](#stdin-and-stdout).

Copying from a file on the server requires a superuser or a member of `pg_read_server_files`, and copying to one a superuser or a member of `pg_write_server_files`; `COPY ... FROM STDIN` and `COPY ... TO STDOUT` work for every role with the table privileges they need.

A file `COPY ... TO` writes on the server gets the mode `0666` less the umask of `serened`, such as `0644`, which lets every user read it. A directory it creates gets the mode `0755` less the umask, which lets every user list it. The same holds for the files and directories `EXPORT DATABASE` writes. `COPY ... TO` replaces a file that already exists with a new one, whatever the old file's mode was; with `USE_TMP_FILE false` it writes into the existing file, which keeps its mode. `serened` creates its own files with the same umask, so a server, WAL or temporary directory it did not create itself needs permissions that keep other users out, as [Security](../../../operate/security/index.md) describes.

Without a list of columns, `COPY` leaves out the [generated columns](create-table.md#generated-columns) in both directions: `COPY ... TO` doesn't write them, and `COPY ... FROM` computes them. `COPY (SELECT * FROM t) TO` writes them too.

## `COPY ... FROM`

`COPY ... FROM` imports data from an external file into an existing table. The data is appended to whatever data is in the table already. The amount of columns inside the file must match the amount of columns in the table `tbl`, and the contents of the columns must be convertible to the column types of the table. In case this is not possible, an error will be thrown.

If a list of columns is specified, `COPY` will only copy the data in the specified columns from the file. If there are any columns in the table that are not in the column list, `COPY ... FROM` will insert the default values for those columns.

A statement that names the format, as `FORMAT csv` or `CSV`, reads the CSV dialect of PostgreSQL: a comma between values, double quotes, a doubled quote inside a quoted value, no header, and an unquoted empty value read as `NULL` while a quoted one (`""`) is an empty string. The dialect is not detected from the file unless `AUTO_DETECT true` asks for it; only the line ending is. Without a format, a CSV file's delimiter, quoting and header are detected, as with `AUTO_DETECT true`, and the values may have the text form of either [`RENDERING`](#rendering). Without a format, a file whose extension names no format, such as `.tbl`, `.tsv` or `.dat`, or that has no extension, is read and written in the `text` format.

For a signed URL, COPY infers the format and compression from the URL path. A URL ending in `/orders.parquet?sig=batch.csv` selects Parquet. The request to storage includes the full query string.

`COPY FROM` accepts `FILE_COMPRESSION` with values `auto`, `gzip`, `zstd` or `none`. For a named file, `auto` checks the signature when the path ends in `.gz` or `.zst`. An explicit codec forces decompression. Use `none` to pass the original bytes to the selected format.

For CSV, text and JSON input, `COMPRESSION` is an alias for `FILE_COMPRESSION`. If both are given, the codecs must agree. The JSON aliases `ndjson` and `jsonl` accept the same options.

<SqlLogicTest id="data/read_compression/copy_gzip" />

Copy the contents of a comma-separated file `test.csv` without a header into the table `test`:

<SqlLogicTest id="reference/sql/statements/copy/example_013" />

Copy the contents of a comma-separated file with a header into the `category` table:

<SqlLogicTest id="reference/sql/statements/copy/example_014" />

Copy the contents of `lineitem.tbl` into the `lineitem` table, where the contents are delimited by a pipe character (`|`):

<SqlLogicTest id="reference/sql/statements/copy/example_015" />

Copy the contents of `lineitem.tbl` into the `lineitem` table, where the delimiter, quote character, and presence of a header are automatically detected:

<SqlLogicTest id="reference/sql/statements/copy/example_016" />

Read the contents of a comma-separated file `names.csv` into the `name` column of the `category` table. Any other columns of this table are filled with their default value:

<SqlLogicTest id="reference/sql/statements/copy/example_017" />

Read the contents of a Parquet file `lineitem.parquet` into the `lineitem` table:

<SqlLogicTest id="reference/sql/statements/copy/example_018" />

Read the contents of a newline-delimited JSON file `lineitem.ndjson` into the `lineitem` table:

<SqlLogicTest id="reference/sql/statements/copy/example_019" />

Read the contents of a JSON file `lineitem.json` into the `lineitem` table:

<SqlLogicTest id="reference/sql/statements/copy/example_020" />

An expression may be used as the source of a `COPY ... FROM` command if it is placed within parentheses.

Read the contents of a file whose path is stored in a variable into the `lineitem` table:

<SqlLogicTest id="reference/sql/statements/copy/example_021" />

Read the contents of a file provided as parameter of a prepared statement into the `lineitem` table:

<SqlLogicTest id="reference/sql/statements/copy/example_022" />

### `COPY ... FROM STDIN`

In `auto` mode the server recognizes gzip and zstd from the first bytes sent by the client. Without an explicit `FORMAT`, it interprets the decoded data as PostgreSQL text. Drivers that send raw bytes can stream a gzip or zstd file directly. In text COPY mode, psql can truncate binary input at a zero byte, causing an unexpected end of the compressed stream. For a compressed CSV in psql, use `\copy orders from program 'gzip -dc orders.csv.gz' (format csv)`.

Over the PostgreSQL wire protocol, `COPY ... FROM STDIN` in the `text`, `csv`, `binary` and `json` formats parses rows on several threads, up to the `threads` setting, while the client is still sending them. In the `json` format, records one per line are parsed in parallel; a JSON array, or values that span lines, are read in order. The table may store the rows in another order than they arrived in, unless the `preserve_insertion_order` setting is on; see [Insertion Order](../../postgresql-compatibility/behavior-differences.md#insertion-order). A client that sends slowly does not keep threads busy: they run other queries until more data arrives. The initial table copy of a [subscription](./create-subscription.md) loads rows the same way. The formats a client can send are listed under [`STDIN` and `STDOUT`](#stdin-and-stdout).

`COPY ... FROM 'file'` in the `text`, `csv` and `binary` formats also parses rows on several threads, with the same ordering rules. For `text`, `csv` and `binary`, a `.gz` or `.zst` suffix selects compression on write and triggers a signature check on read. An uncompressed file and a `.zst` file that `COPY ... TO` wrote load fastest. A `.gz` file, a named pipe and a file with an `ENCODING` other than UTF-8 load slower, because they can only be read from start to end. Reading a gzip file checks the CRC32 and the length in the trailer of each of its members, so a damaged file fails the read instead of returning wrong rows.

In the `text` and `csv` formats every line ends with the line break the first line of the data ends with (`\n`, `\r\n` or `\r`), as in PostgreSQL: any other carriage return or newline fails with `literal carriage return found in data` or `literal newline found in data`, in `csv` with `unquoted carriage return found in data` or `unquoted newline found in data`. A newline or carriage return preceded by a backslash in `text`, or inside quotes in `csv`, is part of the value, not the end of the row. An octal or hexadecimal escape that makes a zero byte or bytes that are not valid UTF-8 fails the row, and so does a zero byte in a `text` or `csv` file or in a string of a `binary` one, as in PostgreSQL.

In the `text` format a line holding only `\.` ends the data. As in PostgreSQL, the line break after it must be the one the data's first line ends with (`\n`, `\r\n` or `\r`), and a `\.` with no line break after it fails with `end-of-copy marker is not alone on its line`. Over STDIN anything after it is ignored, as in PostgreSQL. A file is read by several threads at once, so a line with data after the marker fails with `end-of-copy marker is followed by data`; with `SET threads = 1` the file is read in order and everything after the marker is ignored, as in PostgreSQL. A `\.` elsewhere in a line fails with `end-of-copy marker is not alone on its line`. In the `csv` format `\.` is data.

A `binary` file can also be queried directly with [`read_binary`](../../../data/formats/postgres-binary.md).

In the `binary` format the data ends at the file trailer or, as in PostgreSQL, at the end of a row. Data after the trailer fails with `received copy data after EOF marker`, and a part of a row at the end fails with `unexpected EOF in COPY data`, even a single byte, which PostgreSQL ignores.

### Errors in the Data

In the `text`, `csv` and `binary` formats, a value that does not convert to its column's type fails the `COPY` with the error of that type, and the context of the error names the table, the line, the column and the value. Lines are counted from the start of the data, the header line included, and in the `csv` format a line break inside a quoted value counts too. Given a file `readings.csv`:

```text
1,20.5
x,21.0
3,abc
4,19.75
```

<SqlLogicTest id="reference/sql/statements/copy/value_error" />

The context of this error is `COPY readings, line 2, column sensor: "x"`, which `psql` prints after `CONTEXT:`. A row with more or fewer values than the table has columns fails with `extra data after last expected column` or `missing data for column`, and its context quotes the whole line. In the `binary` format the context counts rows instead of lines, and names the column without the value; a row that doesn't frame (a wrong field count, an invalid field size, a row cut short) is named without a column. When the data has several bad rows, the error is reported for the first of them, also when several threads parse the data.

In the `text` and `csv` formats, `ON_ERROR ignore` skips each row that has a value that does not convert, and loads the other rows:

<SqlLogicTest id="reference/sql/statements/copy/on_error_ignore" />

A row with more or fewer values than the table has columns fails the `COPY` either way. `IGNORE_ERRORS` skips such rows too, and `STORE_REJECTS` records every row it skips in the [rejects tables](../../../data/formats/csv-detection-and-errors.md#retrieving-faulty-csv-lines). When the `COPY` ends, a notice reports how many rows were skipped, here `2 rows were skipped due to data type incompatibility`, or `due to errors` when rows were skipped for other reasons. `LOG_VERBOSITY verbose` adds a notice for each skipped row, such as `skipping row due to data type incompatibility at line 2 for column "sensor": "x"`, and `LOG_VERBOSITY silent` sends no notice. `REJECT_LIMIT n` fails the `COPY` once more than `n` rows are skipped:

<SqlLogicTest id="reference/sql/statements/copy/reject_limit" />

`REJECT_LIMIT` requires `ON_ERROR ignore` or `IGNORE_ERRORS`. None of them is allowed in `COPY ... TO` or in the `binary` format.

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

<DocCallout type="note">

To ensure compatibility with PostgreSQL, SereneDB accepts `COPY ... FROM` statements that do not fully comply with the railroad diagram shown here. For example, the following is a valid statement:

<SqlLogicTest id="reference/sql/statements/copy/example_023" />

</DocCallout>

## `COPY ... TO`

`COPY ... TO` exports data from SereneDB to an external file in any of the formats above, or to the client with [`STDOUT`](#stdin-and-stdout). It has mostly the same set of options as `COPY ... FROM`, however, in the case of `COPY ... TO` the options specify how the file should be written to disk. Any file created by `COPY ... TO` can be copied back into the database by using `COPY ... FROM` with a similar set of options.

The `COPY ... TO` function can be called specifying either a table name, or a query. When a table name is specified, the contents of the entire table will be written into the resulting file. When a query is specified, the query is executed and the result of the query is written to the resulting file.

`COPY ... TO` writes the rows from several threads, so they reach the file in any order, unless the query has an `ORDER BY`, or the `PRESERVE_ORDER` option or the [`preserve_insertion_order`](../../postgresql-compatibility/behavior-differences.md) setting is `true`. Then the file holds the rows in the order of the query.

Copy the contents of the `lineitem` table to a CSV file with a header:

<SqlLogicTest id="reference/sql/statements/copy/example_024" />

Copy the contents of the `lineitem` table to the file `lineitem.tbl`, where the columns are delimited by a pipe character (`|`), including a header line:

<SqlLogicTest id="reference/sql/statements/copy/example_025" />

Write the `lineitem` table to `lineitem.tsv` in the `text` format, with tab separators and no header:

<SqlLogicTest id="reference/sql/statements/copy/example_026" />

With `HEADER`, a `text` file starts with a line of the column names as the query gives them, separated and escaped like the values.

Copy the l_orderkey column of the `lineitem` table to the file `orderkey.tbl`:

<SqlLogicTest id="reference/sql/statements/copy/example_027" />

Copy the result of a query to the file `query.csv`, including a header with column names:

<SqlLogicTest id="reference/sql/statements/copy/example_028" />

Copy the result of a query to the Parquet file `query.parquet`:

<SqlLogicTest id="reference/sql/statements/copy/example_029" />

Copy the result of a query to the newline-delimited JSON file `query.ndjson`:

<SqlLogicTest id="reference/sql/statements/copy/example_030" />

Copy the result of a query to the JSON file `query.json`:

<SqlLogicTest id="reference/sql/statements/copy/example_031" />

An `INSERT`, `UPDATE`, `DELETE` or `MERGE` with a `RETURNING` clause can stand in place of the query. It makes its changes, and the rows it returns are written. Move the orders of a year from a table to a file:

<SqlLogicTest id="reference/sql/statements/copy/returning_001" />

The `RETURN_STATS` option makes `COPY ... TO` return one row per written file, including the filename, row `count`, the file and footer sizes in bytes, per-column statistics (min, max, null count and size) and any partition keys:

<SqlLogicTest id="reference/sql/statements/copy/example_032" />

Note: for nested columns (e.g., structs) the column statistics are defined for each part. For example, if we have a column `name STRUCT(field1 INTEGER, field2 INTEGER)` the column statistics will have stats for `name.field1` and `name.field2`.

An expression may be used as the target of a `COPY ... TO` command if it is placed within parentheses.

Copy the result of a query to a file whose path is stored in a variable:

<SqlLogicTest id="reference/sql/statements/copy/example_033" />

Copy to a file provided as parameter of a prepared statement:

<SqlLogicTest id="reference/sql/statements/copy/example_034" />

Expressions may be used for options as well. Copy to a file using a format stored in a variable:

<SqlLogicTest id="reference/sql/statements/copy/example_035" />

### `COPY ... TO STDOUT`

Over the PostgreSQL wire protocol, `COPY ... TO STDOUT` streams the result to the client as it is written, in every format. A client that reads slower than the `COPY` writes holds it back: the memory the server spends on the unread part stays in proportion to the pieces the format writes at a time (a chunk of rows in `csv`, a row group in `parquet`) and to the number of threads, not to the size of the result. The `COPY`'s threads run other queries while the client catches up, and the `COPY` goes on once the client reads again.

### `COPY ... TO` Options

Zero or more copy options may be provided as a part of the copy operation. The `WITH` specifier is optional, but if any options are specified, the parentheses are required. Parameter values can be passed in with or without wrapping in single quotes. Arbitrary expressions may be used for parameter values.

Any option that is a Boolean can be enabled or disabled in multiple ways. You can write `true`, `ON`, or `1` to enable the option, and `false`, `OFF`, or `0` to disable it. The `BOOLEAN` value can also be omitted, e.g., by only passing `(HEADER)`, in which case `true` is assumed.

With few exceptions, the below options are applicable to all formats written with `COPY`.

| Name                      | Description                                                                                                                                                                                                                                                                                                                                                                                                                                 | Type                  | Default |
| :------------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :-------------------- | :------ |
| `FORMAT`                  | Specifies the copy function to use. The default is selected from the file extension (e.g., `.parquet` results in a Parquet file being written/read). A file extension that names a format SereneDB has no copy function for, such as `.xlsx`, is an error. If the file extension names no format, or the file has none, `TEXT` is selected. SereneDB provides the `TEXT`, `BINARY`, `CSV`, `PARQUET`, `JSON`, `ARROW`, `ARROWS`, `AVRO`, `MARKDOWN` and `BLOB` copy functions. The name is case-insensitive, quoted or not: `FORMAT 'CSV'` is `FORMAT csv`. | `VARCHAR`             | `auto`  |
| `USE_TMP_FILE`            | Whether or not to write to a temporary file first if the original file exists (`target.csv.tmp`). This prevents overwriting an existing file with a broken file in case the writing is cancelled.                                                                                                                                                                                                                                           | `BOOL`                | `auto`  |
| `OVERWRITE_OR_IGNORE`     | Whether or not to allow overwriting files if they already exist. Only has an effect when used with `PARTITION_BY` or `PER_THREAD_OUTPUT`: without it, `OVERWRITE` or `APPEND`, a `COPY` into a directory that holds files fails.                                                                                                                                                                                                                                                                                                                          | `BOOL`                | `false` |
| `OVERWRITE`               | When `true`, all existing files inside targeted directories will be removed, also files the `COPY` would not write, on local disk and in object storage. Only has an effect when used with `PARTITION_BY` or `PER_THREAD_OUTPUT`.                                                                                                                                                                                                                                                                        | `BOOL`                | `false` |
| `APPEND`                  | When `true`, in the event a filename pattern is generated that already exists, the path will be regenerated to ensure no existing files are overwritten. Only has an effect when used with `PARTITION_BY` or `PER_THREAD_OUTPUT`.                                                                                                                                                                                                                                  | `BOOL`                | `false` |
| `FILENAME_PATTERN`        | Set a pattern to use for the filename, can optionally contain `{uuid}` / `{uuidv4}` or `{uuidv7}` to be filled in with a generated [UUID](../types/numeric.md#universally-unique-identifiers-uuids) (v4 or v7, respectively), and `{i}`, which is replaced by an incrementing index. Only has an effect when used with `PARTITION_BY` or `PER_THREAD_OUTPUT`.                                                                                              | `VARCHAR`             | `auto`  |
| `FILE_EXTENSION`          | Set the file extension that should be assigned to the generated file(s).                                                                                                                                                                                                                                                                                                                                                                    | `VARCHAR`             | `auto`  |
| `PER_THREAD_OUTPUT`       | When `true`, the `COPY` command generates one file per thread, rather than one file in total. This allows for faster parallel writing.                                                                                                                                                                                                                                                                                                      | `BOOL`                | `false` |
| `FILE_SIZE_BYTES`         | If this parameter is set, the `COPY` process creates a directory which will contain the exported files. If a file exceeds the set limit (specified as bytes such as `1000` or in human-readable format such as `1k`), the process creates a new file in the directory. This parameter works in combination with `PER_THREAD_OUTPUT`. Note that the size is used as an approximation, and files can be occasionally slightly over the limit. | `VARCHAR` or `BIGINT` | (empty) |
| `PARTITION_BY`            | The columns to partition by using a Hive partitioning scheme, see the [partitioned writes section](../../../data/partitioned-files.md).                                                                                                                                                                                                                                                                     | `VARCHAR[]`           | (empty) |
| `PARTITION_PATH`          | With `PARTITION_BY`, an expression that gives each partition a distinct, nonempty directory relative to the target. Slashes and backslashes separate directories. A `..` component is invalid.                                                                                                                                                                                                              | `VARCHAR`             | (Hive layout) |
| `PRESERVE_ORDER`          | Whether or not to [preserve order](../../postgresql-compatibility/behavior-differences.md) during the copy operation. Defaults to the value of the `preserve_insertion_order` [configuration option](../../settings.md).                                                                                                                                                                                                                      | `BOOL`                | (\*)    |
| `RETURN_FILES`            | Whether or not to include the created filepath(s) (as a `files VARCHAR[]` column) in the query result.                                                                                                                                                                                                                                                                                                                                      | `BOOL`                | `false` |
| `RETURN_STATS`            | Whether or not to return the files and their column statistics that were written as part of the `COPY` statement.                                                                                                                                                                                                                                                                                                                           | `BOOL`                | `false` |
| `WRITE_PARTITION_COLUMNS` | Whether or not to write partition columns into files. Only has an effect when used with `PARTITION_BY`.                                                                                                                                                                                                                                                                                                                                     | `BOOL`                | `false` |

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />

<DocCallout type="tip">
To ensure compatibility with PostgreSQL, SereneDB accepts `COPY ... TO` statements that do not fully comply with the railroad diagram shown here. For example, the following is a valid statement:

<SqlLogicTest id="reference/sql/statements/copy/example_036" />
</DocCallout>

## `STDIN` and `STDOUT`

Over the PostgreSQL wire protocol, `COPY ... FROM STDIN` reads the data from the client and `COPY ... TO STDOUT` sends it to the client. Without `FORMAT`, both use the `text` format. The formats work in these directions:

| Format                  | `COPY ... FROM STDIN` | `COPY ... TO STDOUT` |
| :---------------------- | :-------------------- | :------------------- |
| `text`, `csv`, `binary` | yes                   | yes                  |
| `json`                  | yes                   | yes                  |
| `parquet`               | no                    | yes                  |
| `arrow`                 | no                    | yes                  |
| `arrows`                | yes                   | yes                  |
| `avro`                  | yes                   | yes                  |

In the `json` format, `COPY ... TO STDOUT` sends one JSON object per line, as `COPY ... TO` writes it to a file. A Parquet file, an Arrow IPC file (`arrow`) and an Avro file reach the client whole, ready to be saved as a file. An Avro file has no footer, so it also loads from `STDIN`, read as it arrives. A Parquet file keeps the description of its contents in a footer at the end, which a reader needs before it can read any row, so it loads only from a file, not from `STDIN`:

<SqlLogicTest id="reference/sql/statements/copy/stdin_parquet" />

`COPY ... FROM STDIN` refuses an Arrow IPC file too, with a hint to send an Arrow IPC stream, `FORMAT arrows`, instead. A stream has no footer and is read as it arrives, which makes it the format to send columnar data to SereneDB. With `psql`:

```sh
psql -c "COPY lineitem TO STDOUT (FORMAT parquet)" > lineitem.parquet
psql -c "COPY lineitem TO STDOUT (FORMAT arrows)" > lineitem.arrows
psql -c "COPY lineitem FROM STDIN (FORMAT arrows)" < lineitem.arrows
```

<a id="csv-options"></a>

## `text`, `csv` and `binary` Options

The `text`, `csv` and `binary` formats take the options below, which include those of PostgreSQL's `COPY`. The `binary` format takes only `FREEZE`, `LOG_VERBOSITY`, `FILE_COMPRESSION` on input and `COMPRESSION_LEVEL` on output. The options go together in any combination.

| Name                                  | Formats                 | Description                                                                                                                                                                                                                                                           | Default                                                            |
| :------------------------------------ | :---------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :----------------------------------------------------------------- |
| `HEADER`                              | `text`, `csv`           | `COPY ... TO` writes the column names as the first line. `COPY ... FROM` skips the first line, and with `MATCH` also checks the names in it; see [Header Line](#header-line). Without `HEADER`, `COPY ... TO` in the `csv` format writes no header, as in PostgreSQL. | `false`                                                            |
| `DELIMITER`, `DELIM`, `SEP`           | `text`, `csv`           | One to four bytes between two values of a row, where `'\t'` stands for a tab; see [Delimiter](#delimiter).                                                                                                                                                            | a tab in `text`, `,` in `csv`                                      |
| `NULL`, `NULLSTR`                     | `text`, `csv`           | The string that stands for `NULL`. `COPY ... FROM` also takes a list of strings, as `NULL ['NA', '-']`; see [`NULL` Values](#null-values).                                                                                                                            | `\N` in `text`, an unquoted empty value in `csv`                   |
| `DEFAULT`                             | `text`, `csv`           | `COPY ... FROM` only: the string that stands for the default value of its column; see [Default Values](#default-values).                                                                                                                                              | none                                                               |
| `QUOTE`                               | `csv`                   | The one-byte character that quotes a value, or `''` for a file without quotes.                                                                                                                                                                                        | `"`                                                                |
| `ESCAPE`                              | `csv`                   | The one-byte character before a `QUOTE` character inside a quoted value, or `''` for none.                                                                                                                                                                            | the `QUOTE` character                                              |
| `COMMENT`                             | `text`, `csv`           | The one-byte character that starts a comment; see [Comments](#comments).                                                                                                                                                                                              | none                                                               |
| `NEW_LINE`                            | `text`, `csv`           | The line break: `'\n'`, `'\r'` or `'\r\n'`. `COPY ... TO` takes any string.                                                                                                                                                                                           | `'\n'` in `COPY ... TO`, that of the first line in `COPY ... FROM` |
| `FORCE_QUOTE`                         | `csv`                   | `COPY ... TO` only: a list of columns, or `*` for all, whose values other than `NULL` are always quoted.                                                                                                                                                              | none                                                               |
| `FORCE_NOT_NULL`                      | `csv`                   | `COPY ... FROM` only: a list of columns, or `*` for all, whose values are never `NULL`: a value that matches the `NULL` string is read as that string.                                                                                                                | none                                                               |
| `FORCE_NULL`                          | `csv`                   | `COPY ... FROM` only: a list of columns, or `*` for all, in which a value that matches the `NULL` string is `NULL` even when it is quoted.                                                                                                                            | none                                                               |
| `DATE_FORMAT`, `DATEFORMAT`           | `text`, `csv`           | The [format](../functions/date-formatting.md) of dates.                                                                                                                                                                                                               | ISO 8601                                                           |
| `TIMESTAMP_FORMAT`, `TIMESTAMPFORMAT` | `text`, `csv`           | The [format](../functions/date-formatting.md) of timestamps.                                                                                                                                                                                                          | ISO 8601                                                           |
| `ON_ERROR`                            | `text`, `csv`           | `COPY ... FROM` only: `stop` fails the `COPY` at a value that does not convert to its column's type, `ignore` skips the row; see [Errors in the Data](#errors-in-the-data).                                                                                           | `stop`                                                             |
| `IGNORE_ERRORS`                       | `text`, `csv`           | `COPY ... FROM` only: skips every row with an error, also one with too few or too many values.                                                                                                                                                                        | `false`                                                            |
| `REJECT_LIMIT`                        | `text`, `csv`           | `COPY ... FROM` with `ON_ERROR ignore` or `IGNORE_ERRORS` only: the number of skipped rows above which the `COPY` fails.                                                                                                                                              | none                                                               |
| `LOG_VERBOSITY`                       | `text`, `csv`, `binary` | The notices about skipped rows: `default` reports how many rows were skipped, `verbose` also reports each of them, `silent` reports nothing.                                                                                                                          | `default`                                                          |
| `ENCODING`                            | `text`, `csv`           | The character encoding of the data; see [Encoding](#encoding).                                                                                                                                                                                                        | `UTF8`                                                             |
| `RENDERING`                           | `text`, `csv`           | The text form of the values: `postgres` reads and writes them with PostgreSQL's input and output functions, `duckdb` with DuckDB's casts from and to `VARCHAR` (a list is `[1, 2]` instead of `{1,2}`, a boolean `true` instead of `t`); see [Rendering](#rendering). | `postgres`; `duckdb` in `COPY ... FROM` of a CSV file without `FORMAT`|
| `FILE_COMPRESSION` | `text`, `csv`, `binary` | For input only. `auto` checks the signature, `none` reads raw bytes, and `gzip` or `zstd` forces decompression. | `auto` |
| `COMPRESSION` | `text`, `csv` | Alias for `FILE_COMPRESSION` on input. On output, select `none`, `gzip` or `zstd`. | from the file name on output |
| `COMPRESSION_LEVEL`                   | `text`, `csv`, `binary` | `COPY ... TO` only: the level of a `gzip` file, from 0 to 9, or of a `zstd` file, from -131072 to 22. A lower level compresses faster, a higher one smaller.                                                                                                          | `6` for `gzip`, `3` for `zstd`                                     |
| `PREFIX`, `SUFFIX`                    | `text`, `csv`           | `COPY ... TO` only: text before the first row and after the last one. They are given together, without `HEADER`.                                                                                                                                                      | none                                                               |
| `FREEZE`                              | `text`, `csv`, `binary` | `COPY ... FROM` only: accepted, and has no effect.                                                                                                                                                                                                                    | `false`                                                            |

`COPY ... FROM` in the `text` and `csv` formats also takes these options, which are parameters of [`read_csv`](../../../data/formats/csv.md#parameters) too:

| Name                            | Formats       | Description                                                                                                                                                        | Default                                                             |
| :------------------------------ | :------------ | :----------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------ |
| `AUTO_DETECT`                   | `text`, `csv` | Detects the delimiter, the header and comments, and in the `csv` format the quotes, as far as the statement does not give them.                                    | `true` for a CSV file without `FORMAT`, else `false`                |
| `SAMPLE_SIZE`                   | `text`, `csv` | How many lines `AUTO_DETECT` samples, `-1` for all.                                                                                                                | 20480                                                               |
| `SKIP`                          | `text`, `csv` | How many lines to skip at the start of each file, before the header.                                                                                               | 0                                                                   |
| `NULL_PADDING`                  | `text`, `csv` | Fills the missing values at the end of a short line with `NULL`.                                                                                                   | `false`                                                             |
| `STRICT_MODE`                   | `text`, `csv` | With `false`, reads files that break the format as far as possible: a line with too many values keeps those that fit.                                              | `true`                                                              |
| `QUOTING`                       | `csv`         | `postgres` takes a quote character anywhere in a value and an empty line as a row; `duckdb` takes quotes only around a whole value and skips empty lines.          | `postgres`; `duckdb` with `AUTO_DETECT true` or `STRICT_MODE false` |
| `ALLOW_QUOTED_NULLS`            | `csv`         | Does what `FORCE_NULL *` does.                                                                                                                                     | `false`                                                             |
| `DECIMAL_SEPARATOR`             | `text`, `csv` | The character between the integer and the fraction of a number, `.` or `,`.                                                                                        | `.`                                                                 |
| `THOUSANDS`                     | `text`, `csv` | The character that groups thousands in numbers.                                                                                                                    | none                                                                |
| `UTF8_VALIDATION`               | `text`, `csv` | What happens to a text value that is not valid UTF-8: `strict` fails, `replace` puts `?` in place of each invalid byte sequence, `ignore` drops the invalid bytes. | `strict`                                                            |
| `MAX_LINE_SIZE`                 | `text`, `csv` | The longest line allowed, in bytes.                                                                                                                                | none; 2000000 with `QUOTING duckdb`                                 |
| `STORE_REJECTS`                 | `text`, `csv` | Skips the rows with errors and records them in the [rejects tables](../../../data/formats/csv-detection-and-errors.md#retrieving-faulty-csv-lines).                | `false`                                                             |
| `REJECTS_TABLE`, `REJECTS_SCAN` | `text`, `csv` | The names of the rejects tables; giving one of them stores the rejects.                                                                                            | `reject_errors`, `reject_scans`                                     |
| `REJECTS_LIMIT`                 | `text`, `csv` | The most errors per file to record, `0` for all.                                                                                                                   | 0                                                                   |
| `REJECTS_LINE_SIZE_LIMIT`       | `text`, `csv` | How many bytes of a line to record, `0` for all.                                                                                                                   | 10000                                                               |
| `BUFFER_SIZE`                   | `text`, `csv` | The size of the buffers that hold the file while it is read, in bytes.                                                                                             | `16 * MAX_LINE_SIZE`                                                |
| `PARALLEL`                      | `text`, `csv` | Reads one file with several threads where possible.                                                                                                                | `true`                                                              |

With `SKIP`, `COMMENT` and `HEADER MATCH`, a file that starts with a title and holds comments loads as it is. Given a file `stations.csv`:

```text
Stations of the city
id,name
1,"Harbour, north"
# closed since May
2,Airport
```

<SqlLogicTest id="reference/sql/statements/copy/csv_skip_comment" />

Each option that takes a column list, as `FORCE_NULL (body)`, fails the `COPY` when it names a column the `COPY` does not have. An option given in the wrong direction fails the `COPY` too, as in `COPY FORCE_QUOTE cannot be used with COPY FROM`.

### Header Line

`HEADER` makes `COPY ... TO` write the column names as the first line, and `COPY ... FROM` skip the first line. `HEADER MATCH` also checks that the first line names the columns of the `COPY`, in order, and fails at the first difference. An empty input fails it too, as a first line with one empty field:

<SqlLogicTest id="reference/sql/statements/copy/header_match" />

<SqlLogicTest id="reference/sql/statements/copy/header_match_error" />

### Delimiter

`DELIMITER` has one to four bytes, such as `'||'`, and none of them is a newline or a carriage return.

In the `text` format it doesn't start with a period, a lowercase letter or a digit, and holds no backslash. `COPY ... TO` writes a backslash before every character of a value that equals the first one of the delimiter, whatever the column's type, so the file reads back with the same `DELIMITER`.

In the `csv` format `DELIMITER` must not hold the `QUOTE` character, and the `QUOTE` character must not appear in the `NULL` string. `COPY ... TO` quotes a value that holds the first character of the delimiter, the quote character or a line break, and an empty string, which would otherwise read back as `NULL`.

`DELIMITER` must not appear in the `NULL` string, nor begin in it and end behind it: `NULL '|'` doesn't work with `DELIMITER '||'`, as the three characters `|||` would be read as a delimiter and `|`.

### Comments

With `COMMENT`, `COPY ... FROM` skips a line that begins with that character, after optional spaces. On any other line it drops the text from the character to the end of the line. The character has no such meaning inside quotes in the `csv` format, or after a backslash in the `text` format, so `COPY ... TO` with the same `COMMENT` quotes a value that holds it, or writes a backslash before it. It must differ from the delimiter and the quote character, and must not appear in the `NULL` string.

### `NULL` Values

In the `text` format `\N` stands for `NULL`. In the `csv` format an unquoted empty value is `NULL`, and a quoted empty value `""` is an empty string. The `NULL` option names another string, and `COPY ... FROM` takes a list of them, as `NULL ['', 'NA']`. In the `csv` format a quoted value never matches that string, except in the columns listed in `FORCE_NULL`, and no value matches it in the columns listed in `FORCE_NOT_NULL`. Given a file `notes.csv`:

```text
1,,
2,"",
3,N,"N"
```

<SqlLogicTest id="reference/sql/statements/copy/csv_nulls" />

With `N` for `NULL`, `FORCE_NOT_NULL` for the column `title` and `FORCE_NULL` for the column `body`:

<SqlLogicTest id="reference/sql/statements/copy/csv_force_null" />

### Default Values

`DEFAULT` names a string that, in place of a value, stores the default value of its column. In the `csv` format a quoted value does not match it. The string must differ from the `NULL` string, and a match in a column without a default fails the `COPY` with `unexpected default marker in COPY data`. Given a file `orders.csv`:

```text
1,shipped,5
2,default,default
3,"default",2
```

<SqlLogicTest id="reference/sql/statements/copy/default_marker" />

### Encoding

`ENCODING` names the character encoding of the data: `COPY ... FROM` converts the data from it, and `COPY ... TO` converts the data to it. The encodings are `UTF8`, `LATIN1` and the Unicode encodings `UTF16BE`, `UTF16LE`, `UTF32BE` and `UTF32LE`, where `UTF16` and `UTF32` are little-endian. A name is case-insensitive and may contain `-` and `_`, as in `UTF-8`, and `ISO_8859_1` is another name of `LATIN1`:

<SqlLogicTest id="reference/sql/statements/copy/encoding" />

The other encodings of PostgreSQL are not supported:

<SqlLogicTest id="reference/sql/statements/copy/encoding_unsupported" />

Without `ENCODING`, `COPY ... FROM` reads UTF-8 and fails at a byte sequence that is not valid UTF-8, with `invalid byte sequence for encoding "UTF8"`. `COPY ... TO` fails at a character that its `ENCODING` cannot represent, as in `character with byte sequence 0xe2 0x82 0xac in encoding "UTF8" has no equivalent in encoding "LATIN1"` for the character `€`.

### Rendering

`RENDERING` picks the text form of the values. With `postgres`, the default of a statement that names the format, `COPY` reads and writes them as PostgreSQL does: an array is `{1,2}`, a boolean `t` or `f`. With `duckdb` it reads and writes them as DuckDB's casts from and to `VARCHAR` do: a list is `[1, 2]`, a boolean `true` or `false`; it also reads PostgreSQL's form of them, and is the default when `COPY ... FROM` reads a CSV file without `FORMAT`. The quoting, escaping and `NULL` string stay those of the format:

<SqlLogicTest id="reference/sql/statements/copy/rendering" />

`read_csv` and `read_json` take a `rendering` parameter too, `duckdb` by default; with `rendering = 'postgres'` they read values with PostgreSQL's input functions, except that `read_json` still reads lists, structs and maps from JSON arrays and objects. The `sdb_rendering` [setting](../../settings.md) picks the text form of query results.

## `COPY FROM DATABASE ... TO`

The `COPY FROM DATABASE ... TO` statement copies the entire content from one database to another. This includes the schema, including constraints, indexes, triggers, sequences, functions, macros and the data itself. It needs a superuser. The target uses the schemas that it has already; every other name has to be free there. [Jobs](./create-job.md) and [subscriptions](./create-subscription.md) are not copied, except for the job that [refreshes an index over a view](../../../search/views.md#automatic-refresh).

Copied objects keep their owners, and a sequence owned by a column, such as the one behind a `SERIAL` column, stays owned by that column in the copy. In a temporary database the copied objects belong to the role that runs the statement.

An index over a view is filled with the rows that the view returns in the copy. With `SCHEMA`, one over copied tables is therefore empty, and one over a [view of files](../../../search/files-and-data-lakes.md) is not. The view is read with the rights of its owner in the copy: the statement fails, and copies nothing, when that owner may not [read the files](../../../operate/security/privileges.md#server-files-and-urls), or when the view fails on one of its rows.

The copy uses its own objects: a view, function, default or domain that used a table, function or sequence of the source uses the copied one, however its name was written. A macro, and a function whose body is a string, are copied as they were written, so a name with a database in it still means that database. An object that uses a third database keeps using it. The statement fails, and copies nothing, when the target can't use what an object needs, such as an attached database of the session.

The source can also be a [foreign server](./create-server.md) or an [attached database](./attach.md). From another system come the schemas, the types and the tables with their primary and unique keys and their rows, but no views, defaults or foreign keys. The target is always a database of the server or a temporary one.

<SqlLogicTest id="sql/statements/copy/copy_database_full/example_037" />

To only copy the **schema** of `db1` to `db2` but omit copying the data, add `SCHEMA` to the statement:

<SqlLogicTest id="sql/statements/copy/copy_database_schema/example_038" />

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram3" />

## Format-Specific Options

### Parquet Options

The below options are applicable when writing Parquet files.

| Name                   | Description                                                                                                                                                                                                                                                                                                                                                                                              | Type      | Default                                                         |
| :--------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :-------- | :-------------------------------------------------------------- |
| `COMPRESSION`          | The compression format to use (`uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4`, `lz4_raw`).                                                                                                                                                                                                                                                                                                    | `VARCHAR` | `zstd`                                                          |
| `COMPRESSION_LEVEL`    | Compression level of the pages: from -131072 to 22 for `zstd`, 0 to 9 for `gzip`, 0 to 11 for `brotli` and -65536 to 12 for `lz4` and `lz4_raw`. A lower level compresses faster, a higher one smaller. Other compressions take no level.                                                                                                                                                                | `BIGINT`  | `3` for `zstd`, `6` for `gzip`, `8` for `brotli`, `1` for `lz4` |
| `FIELD_IDS`            | The `field_id` for each column, as in the examples below. Pass `auto` to number the columns and their nested fields in order. A struct in place of an id can also hold `__duckdb_nullable: false`, which writes the field as `REQUIRED`: a `NULL` in it fails the `COPY`. The same option of the `avro` format takes the same struct.                                                                    | `STRUCT`  | (empty)                                                         |
| `ROW_GROUP_SIZE_BYTES` | The size of a row group before compression to aim for, as a number of bytes or a string such as `'2MB'`.                                                                                                                                                                                                                                                                                                | `BIGINT`  | (empty)                                                         |
| `ROW_GROUP_SIZE`       | The target size, i.e., number of rows, of each row group.                                                                                                                                                                                                                                                                                                                                                | `BIGINT`  | 122880                                                          |
| `ROW_GROUPS_PER_FILE`  | Create a new Parquet file if the current one has a specified number of row groups. Each file holds at most that many row groups, also while several threads write. | `BIGINT`  | (empty)                                                         |
| `PARQUET_VERSION`      | The Parquet version to use (`V1`, `V2`).                                                                                                                                                                                                                                                                                                                                                                 | `VARCHAR` | `V1`                                                            |

`BATCH_SIZE`, `BATCH_SIZE_BYTES` and `BATCHES_PER_FILE` are other names of `ROW_GROUP_SIZE`, `ROW_GROUP_SIZE_BYTES` and `ROW_GROUPS_PER_FILE`.

Some examples of `FIELD_IDS` are as follows.

Assign `field_ids` automatically:

<SqlLogicTest id="reference/sql/statements/copy/example_039" />

Sets the `field_id` of column `i` to 42:

<SqlLogicTest id="reference/sql/statements/copy/example_040" />

Sets the `field_id` of column `i` to 42, and column `j` to 43:

<SqlLogicTest id="reference/sql/statements/copy/example_041" />

Sets the `field_id` of column `my_struct` to 42, and column `i` (nested inside `my_struct`) to 43:

<SqlLogicTest id="reference/sql/statements/copy/example_042" />

Sets the `field_id` of column `my_list` to 42, and column `element` (default name of list child) to 43:

<SqlLogicTest id="reference/sql/statements/copy/example_043" />

Sets the `field_id` of column `my_map` to 42, and columns `key` and `value` (default names of map children) to 43 and 44:

<SqlLogicTest id="reference/sql/statements/copy/example_044" />

A column of a PostgreSQL type that Parquet has no type for, such as `macaddr` or `int4range`, is written as its text; see [PostgreSQL Types](../../../data/formats/parquet.md#postgresql-types).

### JSON Options

The below options are applicable when writing `JSON` files.

| Name                | Description                                                                                                                                                                                                                                             | Type      | Default                        |
| :------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :-------- | :----------------------------- |
| `ARRAY`             | Whether to write a JSON array. If `true`, a JSON array of records is written, if `false`, newline-delimited JSON is written                                                                                                                             | `BOOL`    | `false`                        |
| `COMPRESSION`       | The compression type for the file. By default this will be detected automatically from the file extension (e.g., `file.json.gz` will use `gzip`, `file.json.zst` will use `zstd`, and `file.json` will use `none`). Options are `none`, `gzip`, `zstd`. | `VARCHAR` | `auto`                         |
| `COMPRESSION_LEVEL` | The level of a `gzip` file, from 0 to 9, or of a `zstd` file, from -131072 to 22. A lower level compresses faster, a higher one smaller.                                                                                                                | `BIGINT`  | `6` for `gzip`, `3` for `zstd` |
| `DATEFORMAT`        | Specifies the date format to use when writing dates. See [Date Format](../functions/date-formatting.md).                                                                                                                                                  | `VARCHAR` | (empty)                        |
| `TIMESTAMPFORMAT`   | Specifies the date format to use when writing timestamps. See [Date Format](../functions/date-formatting.md).                                                                                                                                             | `VARCHAR` | (empty)                        |

Sets the value of column `hello` to `HELLO!` and outputs the results to `hello.json`:

<SqlLogicTest id="reference/sql/statements/copy/example_045" />

Sets the value of column `num_list` to `[1,2,3]` and outputs the results to `numbers.json`:

<SqlLogicTest id="reference/sql/statements/copy/example_046" />

Sets the value of column `compression_type` to `gzip_explicit` and outputs the results to `compression.json.gz` with explicit compression:

<SqlLogicTest id="reference/sql/statements/copy/example_047" />

Sets all values of single rows to be returned as nested arrays to `array_true.json`:

<SqlLogicTest id="reference/sql/statements/copy/example_048" />

Sets all values of single rows to be returned as non-nested arrays to `array_false.json`:

<SqlLogicTest id="reference/sql/statements/copy/example_049" />

`COPY ... FROM` in the `json` format accepts `NaN`, `Infinity` and trailing commas in the data, and refuses them with `STRICT true`.

### Arrow Options

The `arrow` format writes an Arrow IPC file, which ends with a footer through which a reader can go to any record batch. The `arrows` format writes an Arrow IPC stream, which has no footer and is read from start to end, so it can be sent through a pipe or over `STDIN`. `COPY ... FROM` and `read_arrow` read both. Their options, such as `COMPRESSION` and `ROW_GROUP_SIZE`, are listed under [Writing Arrow Files](../../../data/formats/arrow.md#writing-arrow-files).

### Avro Options

The `avro` format reads and writes Avro object container files. The options for writing them, such as `COMPRESSION` and `FIELD_IDS`, are listed under [Writing Avro Files](../../../data/formats/avro.md#writing-avro-files).

### BLOB Options

The `BLOB` format option allows you to select a single column of a SereneDB table into a `.blob` file. The column must be cast to the `BLOB` data type. For details on casting, see [Casts by type](../expressions/casting.md#casting-operations-matrix).

The below options are applicable when writing `BLOB` files.

| Name                | Description                                                                                                                                                                                                                                             | Type      | Default                        |
| :------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :-------- | :----------------------------- |
| `COMPRESSION`       | The compression type for the file. By default this will be detected automatically from the file extension (e.g., `file.blob.gz` will use `gzip`, `file.blob.zst` will use `zstd`, and `file.blob` will use `none`). Options are `none`, `gzip`, `zstd`. | `VARCHAR` | `auto`                         |
| `COMPRESSION_LEVEL` | The level of a `gzip` file, from 0 to 9, or of a `zstd` file, from -131072 to 22. A lower level compresses faster, a higher one smaller.                                                                                                                | `BIGINT`  | `6` for `gzip`, `3` for `zstd` |

Type casts the string value `foo` to the `BLOB` data type and outputs the results to `blob_output.blob`:

<SqlLogicTest id="reference/sql/statements/copy/example_050" />

Type casts the string value `foo` to the `BLOB` data type and outputs the results to `blob_output_gzip.blob.gz` with `gzip` compression:

<SqlLogicTest id="reference/sql/statements/copy/example_051" />

## Limitations

`COPY ... FROM STDIN` and `COPY ... TO STDOUT` take at most 14,996 columns; see [Limits](../../limits.md).

`COPY` does not support copying between tables. To copy between tables, use an [`INSERT statement`](./insert.md):

<SqlLogicTest id="reference/sql/statements/copy/example_052" />
