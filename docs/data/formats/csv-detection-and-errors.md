---
redirect_from:
    - /docs/data_import_and_export/csv/auto_detection
    - /docs/data_import_and_export/csv/reading_faulty_csv_files
title: CSV detection and faulty files
description: "See how read_csv detects a CSV file's dialect, types and header, check the result with sniff_csv, and skip or store the lines it can't read."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import useBaseUrl from "@docusaurus/useBaseUrl";

A CSV file doesn't say how it is written, and files differ in delimiter, quoting, header and value formats. `read_csv` works these out from a sample of the file. This page explains what it detects and how to check and correct the result, then how to read files with broken lines: get a clear error, skip the lines or store them in tables for cleanup.

<a id="detection-steps"></a>

## What `read_csv` detects

`read_csv` detects, in this order:

- the dialect: delimiter, quote and escape characters
- the type of each column
- whether the first line is a header

It detects every option you leave unset. Set an option yourself when detection gets it wrong, for example a delimiter: `read_csv('file.csv', delim = '|')`.

### Sample size

Detection looks at a sample of the file, by default its first 20,480 lines. `sample_size` changes the number of lines, and `sample_size = -1` makes detection read the whole file:

<SqlLogicTest id="data/formats/csv-detection-and-errors/sample_size" />

A value further down the file that doesn't fit the type chosen from the sample makes the read fail when it reaches that value. The error suggests a larger sample or a type set by hand.

### Dialect detection

SereneDB tries to split the sample with each combination of these values:

| Parameter | Values tried |
| :-- | :-- |
| `delim` | `,` `\|` `;` `\t` |
| `quote` | `"` `'` (none) |
| `escape` | `"` `'` `\` (none) |
| `comment` | `#` (none) |

It keeps the combination that gives every line the same number of columns, and of those the one that gives the most columns.

Take this <a href={useBaseUrl("/files/docs/flights.csv")} download>`flights.csv`</a>:

```csv
FlightDate|UniqueCarrier|OriginCityName|DestCityName
1988-01-01|AA|New York, NY|Los Angeles, CA
1988-01-02|AA|New York, NY|Los Angeles, CA
1988-01-03|AA|New York, NY|Los Angeles, CA
```

- `|` splits every line into 4 columns.
- `,` splits the first line into 1 column and the others into 3.
- `;` and `\t` leave every line as 1 column.

Only `|` gives every line the same count of more than one column, so SereneDB picks `|` as the delimiter.

### Type detection

With the dialect known, SereneDB picks a type for each column: it tries to convert the column's sampled values to each candidate type, drops the types that fail, and takes the first remaining type in this list:

<div className="docs-table-monospace">

| Types |
| :-- |
| NULL |
| BOOLEAN |
| TIME |
| DATE |
| TIMESTAMP |
| TIMESTAMPTZ |
| BIGINT |
| DOUBLE |
| VARCHAR |

</div>

Any value converts to `VARCHAR`, so a column that fits no other type becomes `VARCHAR`. In `flights.csv`, `FlightDate` becomes `DATE` and the other columns `VARCHAR`. A column with no values at all also becomes `VARCHAR`.

`COPY` into a table skips this step and uses the table's column types.

The [`auto_type_candidates`](csv.md#auto_type_candidates-details) parameter sets which types detection may choose; `VARCHAR` is always added. It can also name these types, listed in the order they are preferred:

<div className="docs-table-monospace">

| Types |
| :-- |
| TINYINT |
| SMALLINT |
| INTEGER |
| DECIMAL |
| FLOAT |

</div>

`all_varchar = true` turns type detection off and reads every column as `VARCHAR`, as written in the file.

Quotes don't affect type detection: `"42"` and `42` both read as a number.

#### Overriding type detection

Detection chooses among a few types only. To read a column as any other type, set it with `types`, in one of two forms:

- A list, matched to the columns by position, for example `types = ['INTEGER', 'VARCHAR', 'DATE']`.
- A struct of column names and types, which sets only the columns it names, for example `types = {'quarter': 'INTEGER'}`.

`types` accepts every type, including ones `auto_type_candidates` doesn't. To find how to write a type, use [`typeof`](../../reference/sql/functions/utility.md#typeofexpression) or the `column_type` column of [`DESCRIBE`](../../reference/sql/statements/describe.md). The `Columns` column of [`sniff_csv`](#sniff_csv-function) gives every column's detected name and type, a good start for your own list.

### Header detection

The first line is taken as the header when its values don't fit the types detected for the rest of the file. In `flights.csv`, the first line holds text where the other lines hold a `DATE` in `FlightDate`, so it becomes the header and gives the column names.

A file without a header gets the column names `column0`, `column1` and so on.

When every column is `VARCHAR`, the header can't be told from the data. SereneDB then assumes the file has a header; set `header = false` if it doesn't.

### Dates and timestamps

By default, dates, times and timestamps are read in [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601) form. For other forms, `dateformat` and `timestampformat` take a [format string](../../reference/sql/functions/date-formatting.md).

Detection also tries other date and timestamp forms. Some values fit more than one: `01-02-2000` may be the 1st of February or the 2nd of January. A later value often settles it: `21-02-2000` can only be day-month-year, since there is no month 21.

When the sample doesn't settle it, SereneDB takes the first form in the lists below that fits, so ISO 8601 wins over `%m-%d-%Y`. Set `dateformat` or `timestampformat` if it picks the wrong one.

Date forms tried for `dateformat`, first match wins:

<div className="docs-table-monospace">

| dateformat |
| :-- |
| ISO 8601 |
| %y-%m-%d |
| %Y-%m-%d |
| %d-%m-%y |
| %d-%m-%Y |
| %m-%d-%y |
| %m-%d-%Y |

</div>

Timestamp forms tried for `timestampformat`, first match wins:

<div className="docs-table-monospace">

| timestampformat |
| :-- |
| ISO 8601 |
| %y-%m-%d %H:%M:%S |
| %Y-%m-%d %H:%M:%S |
| %d-%m-%y %H:%M:%S |
| %d-%m-%Y %H:%M:%S |
| %m-%d-%y %I:%M:%S %p |
| %m-%d-%Y %I:%M:%S %p |
| %Y-%m-%d %H:%M:%S.%f |

</div>

### Several files

When one `read_csv` reads [several files](../many-files.md), the names and types of the columns come from the first files. The rest is detected for each file on its own: the lines above its header, its delimiter and quotes, and the form of its dates and timestamps. So one read can combine files that different tools wrote, such as `boston.csv`:

```csv
shop,day,total
Boston,01/25/2020,10
Boston,02/03/2020,20
```

And `berlin.csv`:

```csv
Sales report
shop;day;total
Berlin;25.01.2020;30
'Berlin; Mitte';03.02.2020;40
```

Both are read with their own form:

<SqlLogicTest id="data/formats/csv-detection-and-errors/several_files" />

If the dates of a file could be in more than one form, such as `03/04/2020`, the day and the month are read in the order of the first file that has dates. An option you set applies to every file.

## `sniff_csv` function

`sniff_csv(filename)` runs detection alone and returns what it found as one row. Its optional `sample_size` parameter sets how many lines to sample.

<SqlLogicTest id="data/formats/csv-detection-and-errors/sniff_csv" />

| Column | Holds | Example |
| :-- | :-- | :-- |
| `delimiter` | the delimiter | `,` |
| `quote` | the quote character, `(empty)` when there is none | `"` |
| `escape` | the escape character, `(empty)` when there is none | `\` |
| `newlinedelimiter` | the line break | `\r\n` |
| `comment` | the comment character, `(empty)` when there is none | `#` |
| `skiprows` | the number of lines skipped at the start | 1 |
| `hasheader` | whether the file has a header | `true` |
| `columns` | the name and type of each column, as a list of structs | `{"(name,VARCHAR)","(age,BIGINT)"}` |
| `dateformat` | the date format | `%d/%m/%Y` |
| `timestampformat` | the timestamp format | `%Y-%m-%dT%H:%M:%S.%f` |
| `userarguments` | the arguments `sniff_csv` was called with | `sample_size=1000` |
| `prompt` | a `read_csv` call with the detected settings | `FROM read_csv('my_file.csv', auto_detect=false, delim=',', ...)` |

### Prompt

`prompt` holds a ready-made query that reads the file with every detected setting written out. Copy it and change what detection got wrong:

<SqlLogicTest id="data/formats/csv-detection-and-errors/sniff_csv_prompt" />

## Structural errors

Some lines in a CSV file can't be read into the expected columns. The examples here use this table:

<SqlLogicTest id="data/formats/csv-detection-and-errors/people_table" />

SereneDB reports these kinds of error:

- `CAST`: a value doesn't convert to its column's type. The line `Pedro,The 90s` gives this error, since `The 90s` isn't a date.
- `MISSING COLUMNS`: a line has fewer columns than expected. The table has two columns, so the line `Pedro` gives this error.
- `TOO MANY COLUMNS`: a line has more columns than expected, such as `Pedro,01-01-1992,pdet`.
- `UNQUOTED VALUE`: a quoted value is followed by more text before the delimiter. With `quote = '"'`, the line `"pedro"holanda, 01-01-1992` gives this error.
- `LINE SIZE OVER MAXIMUM`: a line is longer than `max_line_size`, which is 2,000,000 bytes by default. With `max_line_size = 20`, the line `Pedro Holanda, 01-01-1992` gives this error.
- `INVALID ENCODING`: a line isn't valid in the file's encoding. SereneDB reads UTF-8, UTF-16 and Latin-1 files; in a UTF-8 file, the line `pedro\xff\xff, 01-01-1992` gives this error.

<a id="anatomy-of-a-csv-error"></a>

### What an error message shows

By default the first structural error stops the read and returns an error. The message carries what you need to find and fix the problem in the file. Here a value doesn't convert to the column's type:

<SqlLogicTest id="data/formats/csv-detection-and-errors/error_message" />

The message gives the line number and the original line, the column being converted and why its value failed. It goes on with the column's type and whether you set the type or detection chose it, and with every reader option in effect, each marked when it was auto-detected. For a detected type it suggests fixes: set the column's type yourself, for example `types = {'birth_date': 'VARCHAR'}`, read a larger sample with `sample_size = -1`, or load with `COPY` into a table, which takes the types from the table.

<a id="using-the-ignore_errors-option"></a>

## Skip faulty lines with `ignore_errors`

To read the good lines of a file and leave out the faulty ones, set `ignore_errors = true`. Each line with an error of any kind listed under [Structural errors](#structural-errors) is skipped. The example uses a cast error.

The file <a href={useBaseUrl("/files/docs/faulty.csv")} download>`faulty.csv`</a> holds:

```csv
Pedro,31
Oogie Boogie, three
```

Reading it with an `INTEGER` second column fails, because `three` isn't a number:

<SqlLogicTest id="data/formats/csv-detection-and-errors/cast_error" />

With `ignore_errors`, the second line is skipped and the first comes back:

<SqlLogicTest id="data/formats/csv-detection-and-errors/ignore_errors" />

A column the query doesn't use isn't converted, so its faulty values cause no error. Selecting only `name` returns both lines, because `age` is never read:

<SqlLogicTest id="data/formats/csv-detection-and-errors/unused_column" />

## Faulty values in filtered rows

The filters of a query's `WHERE` clause are applied as the file is read, before the other columns of a row are converted. A faulty value in a row that a filter removes therefore causes no error, unless the filter uses its column. Reading only Pedro's row from `faulty.csv` works without `ignore_errors`:

<SqlLogicTest id="data/formats/csv-detection-and-errors/filtered_rows" />

With `store_rejects`, every value is converted, also in the rows a filter removes, so the [rejects tables](#retrieving-faulty-csv-lines) record every faulty value.

## Retrieving faulty CSV lines

To clean up a file you need to know which lines are broken and why. With `store_rejects = true`, `read_csv` skips the faulty lines and records them in two temporary tables:

1. `reject_scans` describes each read of a file that had faulty lines, with the settings it used.
2. `reject_errors` holds one row per error, with the line it came from and the read it belongs to.

Every kind of [structural error](#structural-errors) is recorded. A line with several errors gets one row per error.

The two tables belong to your session. Other sessions can use the same names without affecting your file IDs or errors. Within a session, reuse the same pair of names or choose two unused names.

### Reject scans

`reject_scans` has these columns:

| Column | Holds | Type |
| :-- | :-- | :-- |
| `scan_id` | a number that identifies the read | `UBIGINT` |
| `file_id` | a number that identifies the file within the read, since one read may cover several files | `UBIGINT` |
| `file_path` | the file's path | `VARCHAR` |
| `delimiter` | the delimiter, such as `;` | `VARCHAR` |
| `quote` | the quote character, such as `"` | `VARCHAR` |
| `escape` | the escape character, such as `"` | `VARCHAR` |
| `newline_delimiter` | the line break, such as `\r\n` | `VARCHAR` |
| `skip_rows` | the number of lines skipped at the start of the file | `UINTEGER` |
| `has_header` | whether the file has a header | `BOOLEAN` |
| `columns` | the names and types of all columns | `VARCHAR` |
| `date_format` | the date format | `VARCHAR` |
| `timestamp_format` | the timestamp format | `VARCHAR` |
| `user_arguments` | the reader options you set yourself | `VARCHAR` |

### Reject errors

`reject_errors` has these columns:

| Column | Holds | Type |
| :-- | :-- | :-- |
| `scan_id` | the read the error belongs to; join on it with `reject_scans` | `UBIGINT` |
| `file_id` | the file within the read; join on it with `reject_scans` | `UBIGINT` |
| `line` | the line number in the file | `UBIGINT` |
| `line_byte_position` | the byte offset where the line starts | `UBIGINT` |
| `byte_position` | the byte offset of the error | `UBIGINT` |
| `column_idx` | the column's position, when the error is in one column | `UBIGINT` |
| `column_name` | the column's name, when the error is in one column | `VARCHAR` |
| `error_type` | the kind of error, one of `CAST`, `MISSING COLUMNS`, `TOO MANY COLUMNS`, `UNQUOTED VALUE`, `LINE SIZE OVER MAXIMUM`, `INVALID ENCODING` and `INVALID STATE` | `ENUM` |
| `csv_line` | the original line | `VARCHAR` |
| `error_message` | the error message | `VARCHAR` |

### Parameters

These `read_csv` parameters control the rejects tables:

| Name | Description | Type | Default |
| :-- | :-- | :-- | :-- |
| `store_rejects` | Skip faulty lines and record them in the rejects tables. | `BOOLEAN` | `false` |
| `rejects_scan` | Name of the temporary table that describes the reads. | `VARCHAR` | `reject_scans` |
| `rejects_table` | Name of the temporary table that lists the faulty lines. | `VARCHAR` | `reject_errors` |
| `rejects_limit` | The most faulty lines per file to record. `0` records them all. | `BIGINT` | `0` |

Set `store_rejects = true` to record the faulty lines:

<SqlLogicTest id="data/formats/csv-detection-and-errors/store_rejects" />

Then query `reject_scans` and `reject_errors` to see what was left out:

<SqlLogicTest id="data/formats/csv-detection-and-errors/reject_scans" />

<SqlLogicTest id="data/formats/csv-detection-and-errors/reject_errors" />
