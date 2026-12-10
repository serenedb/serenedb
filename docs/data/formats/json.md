---
redirect_from:
    - /docs/data_import_and_export/json/overview
    - /docs/data_import_and_export/json/loading_json
    - /docs/data_import_and_export/json/writing_json
    - /docs/data_import_and_export/json/format_settings
    - /docs/data_import_and_export/json/caveats
    - /docs/cookbook/file_formats/json_import
    - /docs/cookbook/file_formats/json_export
    - /docs/guides/file_formats/json_import
    - /docs/guides/import/json_import
    - /docs/preview/guides/file_formats/json_import
    - /docs/stable/guides/file_formats/json_import
    - /docs/guides/file_formats/json_export
    - /docs/guides/import/json_export
    - /docs/preview/guides/file_formats/json_export
    - /docs/stable/guides/file_formats/json_export
title: "Read and Write JSON Files with SQL"
description: "Query a JSON or NDJSON file with SELECT * FROM 'file.json': SereneDB finds the layout, the columns and their types. Load JSON into tables with COPY and write query results as JSON."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB reads JSON files as tables. It works out how the file is laid out, which keys become columns and what type each column has, so a `SELECT` over the file's path is all it takes. It reads newline-delimited JSON (NDJSON, JSON Lines), arrays of objects and files of concatenated JSON values, and it writes query results back as JSON with `COPY ... TO`.

## Read a JSON file

Take a file `events.json` with one JSON object per line:

```json
{"id": 1, "customer": "ana", "action": "login", "at": "2026-03-02 09:15:00", "device": {"os": "linux", "mobile": false}}
{"id": 2, "customer": "ben", "action": "purchase", "at": "2026-03-02 09:20:00", "device": {"os": "ios", "mobile": true}, "amount": 49.9}
{"id": 3, "customer": "ana", "action": "logout", "at": "2026-03-02 10:05:00", "device": {"os": "linux", "mobile": false}}
```

Put its path where a table name would go:

<SqlLogicTest id="data/formats/json/read_file" />

Each key becomes a column, and a record without a key gets `NULL` in that column. A nested object becomes a composite column, whose fields a query reads with a dot. `read_json` does the same as the bare path and takes [parameters](#read-parameters):

<SqlLogicTest id="data/formats/json/read_nested" />

SereneDB reads files on the server, so the path is a path on the server's machine or in its container; [Parquet](parquet.md#start-serenedb-with-your-files-mounted) shows how to mount a folder into the container. A bare path works for names that end in `.json`, `.jsonl` or `.ndjson`, also with `.gz` or `.zst` after them. Other names need `read_json`.

## Columns and types

`DESCRIBE` shows the columns and types SereneDB found:

<SqlLogicTest id="data/formats/json/describe" />

SereneDB gives each key a type from the values it sees:

- Whole numbers become `BIGINT` and other numbers `DOUBLE`.
- `true` and `false` become `BOOLEAN`.
- Strings become `VARCHAR`, unless every value has one of these forms:
    - a date, which becomes `DATE`
    - a time, which becomes `TIME`
    - a timestamp, which becomes `TIMESTAMP`, or `TIMESTAMP WITH TIME ZONE` when it has an offset
    - a UUID, which becomes `UUID`
- Arrays become lists, and objects become composite types.
- A key whose values have different types becomes `JSON`.

Here the third reading is a string, so the column is `JSON`:

<SqlLogicTest id="data/formats/json/mixed_types" />

SereneDB finds the types from the first 20,480 records, across at most 32 files. A value after them that does not fit its column fails the query. A key that is `null` in all of them gets the type `NULL`, and its later values read as `NULL`: raise `sample_size`, or set the columns yourself. Here `sample_size = 2` leaves out the third record:

<SqlLogicTest id="data/formats/json/sample_size" />

`sample_size = -1` finds the types from every record of the files it samples.

### Set the columns yourself

`columns` names the keys to read and their types, and skips the detection. Keys that are not listed are not read:

<SqlLogicTest id="data/formats/json/columns" />

A key matches a column name in any case, and an exact match wins. A record without the key gets `NULL`.

Dates and timestamps in another format need `dateformat` and `timestampformat`, written with the [format specifiers](../../sql/functions/dateformat.md) of `strptime`:

<SqlLogicTest id="data/formats/json/date_formats" />

## File layouts {#format-settings}

`format` tells SereneDB how the JSON values follow each other in the file. With the default, `auto`, it works this out from the file:

| `format` | The file holds |
| :-- | :-- |
| `newline_delimited` (or `nd`) | one JSON value per line |
| `array` | one JSON array, whose elements are the records |
| `unstructured` | JSON values one after another, each of which may span several lines |

An array of objects reads like NDJSON:

```json
[
  {"id": 1, "name": "Ada"},
  {"id": 2, "name": "Bob"}
]
```

<SqlLogicTest id="data/formats/json/format_array" />

A `format` that does not match the file fails, and the error suggests another:

<SqlLogicTest id="data/formats/json/format_error" />

`records` decides whether the values are records whose keys become columns. With the default, `auto`, objects are records, and other values, such as arrays or numbers, go into one column named `json`. Here each line is an array:

<SqlLogicTest id="data/formats/json/records_false" />

`records = true` fails on values that are not objects, and `records = false` puts each whole value into the `json` column, objects too.

`read_json_objects` returns each JSON value as it is in the file, in a `json` column of type `json`, and leaves the parsing to the query:

<SqlLogicTest id="data/formats/json/json_objects" />

## Many and compressed files

`read_json` reads a glob pattern, such as `'/data/logs/*.json'`, or a list of paths as one table. Keys from all the files become columns, and a file without a key gets `NULL` in that column. The parameters `filename`, `hive_partitioning` and `union_by_name` work as for [many Parquet files](parquet.md#tips-for-reading-parquet-files); see [Multiple Files](../../data_import_and_export/multiple_files/overview.md).

A file whose name ends in `.gz` or `.zst` is decompressed while it is read. For other names, `compression` names the codec, `gzip` or `zstd`:

<SqlLogicTest id="data/formats/json/compressed" />

## Parsing rules

SereneDB reads standard JSON and accepts three more forms by default: the numbers `NaN`, `Infinity` and `-Infinity`, and a comma after the last element of an array or object. `lenient.json` holds all three:

```json
{"a": NaN, "b": [1, 2,], "c": -Infinity,}
```

<SqlLogicTest id="data/formats/json/lenient" />

`strict = true` refuses them:

<SqlLogicTest id="data/formats/json/strict" />

A parse error names the file, the line or the record, and the byte at which parsing stopped, counted from 1. A byte order mark at the start of a file is skipped, and anywhere else it fails with `byte order mark (BOM) is not supported`. Values may nest to any depth.

`ignore_errors = true` turns a value that does not convert to its column's type into `NULL`. In a newline-delimited file, it also turns a line that is not valid JSON into a row of `NULL`s. In this `broken.json`, the second line breaks off and the fourth has a string `id`:

```json
{"id": 1, "name": "Ada"}
{"id": 2, "name":
{"id": 3, "name": "Cy"}
{"id": "four", "name": "Dee"}
```

<SqlLogicTest id="data/formats/json/ignore_errors" />

In the other layouts, a parse error fails the query even with `ignore_errors`. SereneDB finds the layout from the first line, so when that line is broken, name the layout with `format = 'newline_delimited'`.

## Filters while reading

SereneDB applies the conditions of the `WHERE` clause while it reads a JSON file, including conditions on nested fields. `EXPLAIN` shows them as a `Column Filter` of the scan:

<SqlLogicTest id="data/formats/json/filter_explain" />

The other columns of a record are converted only when the record passes the filter. A value that does not convert therefore causes no error when its record is filtered out. In `readings.json` above, the third `reading` is `"n/a"`:

<SqlLogicTest id="data/formats/json/filter_skips_values" />

## Load JSON into a table

`CREATE TABLE ... AS` creates a table with the columns and types SereneDB finds:

<SqlLogicTest id="data/formats/json/create_table" />

`COPY ... FROM` loads a JSON file into an existing table. Each key goes to the column of the same name in any case, keys without a column are skipped, and columns without a key get `NULL`. The file can be in any of the layouts above:

<SqlLogicTest id="data/formats/json/copy_from" />

`FORMAT json` selects the format for names that do not end in `.json`. `COPY ... FROM` takes the [parameters](#read-parameters) of `read_json` as options, such as `DATEFORMAT` or `STRICT`, except the ones for many files:

<SqlLogicTest id="data/formats/json/copy_from_option" />

`COPY ... FROM STDIN (FORMAT json)` loads JSON that the client sends, as with `psql`:

```bash
psql -h localhost -p 7890 -U postgres \
  -c "COPY purchases FROM STDIN (FORMAT json)" < events.json
```

In the local shell, `serenedb shell`, `read_json('/dev/stdin')` reads what a pipe sends:

```bash
cat events.json | serenedb shell -c "SELECT * FROM read_json('/dev/stdin')"
```

## Write JSON files

`COPY ... TO` a name that ends in `.json` writes one JSON object per row, one per line, with the column names as keys:

<SqlLogicTest id="data/formats/json/copy_to" />

`ARRAY true` writes one JSON array that holds the objects:

<SqlLogicTest id="data/formats/json/copy_to_array" />

The file holds:

```json
[
	{"id":1,"customer":"ana"},
	{"id":2,"customer":"ben"},
	{"id":3,"customer":"ana"}
]
```

Values are written as follows:

- Numbers, including `numeric`, are written as JSON numbers, and booleans as `true` and `false`.
- `NULL` is written as `null`, with its key kept.
- Lists and arrays become JSON arrays, and composite values become objects.
- `json` and `jsonb` values are written as JSON.
- Values of the date and time types, UUIDs, `inet` and `cidr` are written as strings.

`DATEFORMAT` and `TIMESTAMPFORMAT` set how dates and timestamps are written:

<SqlLogicTest id="data/formats/json/copy_to_formats" />

A name that ends in `.json.gz` or `.json.zst` writes a compressed file, and `COMPRESSION` sets the codec for any name. `COPY ... TO STDOUT (FORMAT json)` sends the JSON to the client.

### Write options

`COPY ... TO` takes these options for JSON files, beside the [options of every format](../../sql/statements/copy/index.md#copy--to-options) such as `PARTITION_BY`:

| Option | Default | Description |
| :-- | :-- | :-- |
| `ARRAY` | `false` | Writes one JSON array of the rows. Without it, each row is a line of its own. |
| `COMPRESSION` | from the name | `gzip`, `zstd` or `none`. A name ending in `.gz` or `.zst` selects `gzip` or `zstd`. |
| `COMPRESSION_LEVEL` | `6` for `gzip`, `3` for `zstd` | The level of the codec: 0 to 9 for `gzip`, -131072 to 22 for `zstd`. |
| `DATEFORMAT` | `YYYY-MM-DD` | The [format](../../sql/functions/dateformat.md) of dates. |
| `TIMESTAMPFORMAT` | `YYYY-MM-DD HH:MM:SS` | The [format](../../sql/functions/dateformat.md) of timestamps. |
| `ENCODING` | `UTF8` | The character encoding of the file; see [Encoding](../../sql/statements/copy/index.md#encoding). |

An option that does not apply to JSON, such as `HEADER`, fails with `Unknown option for COPY ... TO ... (FORMAT JSON)`.

## GeoJSON

`FORMAT geojson` writes a GeoJSON `FeatureCollection` with one feature per row, and `FORMAT geojsonl` writes one feature per line. The `GEOMETRY` column becomes the feature's geometry, a column named `id` its `id`, and the other columns its properties. Reading a `.geojson` or `.geojsonl` file gives a `geometry` column, the `id` and a column per property:

<SqlLogicTest id="data/formats/json/geojson" />

These options shape the features:

- `GEOMETRY_COLUMN` names the geometry column when the rows have more than one. The other `GEOMETRY` columns are written as properties. `GEOMETRY_COLUMN NULL` writes features without a geometry.
- `ID_COLUMN` names the column that holds the feature id, and `ID_COLUMN NULL` writes no id.
- `BBOX true` adds the bounding box of each geometry.

A `COPY` whose rows have no `GEOMETRY` column fails with an error that suggests `GEOMETRY_COLUMN NULL`. `read_json` takes `geojson = true` to read other names as GeoJSON, and `geojson = false` to read a `.geojson` file as plain JSON.

## Query JSON values {#indexing}

A column of type `json` holds JSON as it is in the file. `->` takes a key or an array position and returns `json`, and `->>` returns the value as text. Positions in a JSON array count from 0:

<SqlLogicTest id="data/formats/json/query_values" />

The same key read as a list counts from 1, as every SQL array does:

<SqlLogicTest id="data/formats/json/query_list" />

Comparisons of `json` values compare their text. Values that differ in spacing, number format or key order are not equal:

<SqlLogicTest id="data/formats/json/json_equality" />

[JSON Functions](../../data_import_and_export/json/json_functions.md) lists the operators and functions that extract, build and transform JSON, and [JSON Type](../../data_import_and_export/json/json_type.md) describes the `json` type.

## Read parameters

| Function | Description | Aliases |
| :-- | :-- | :-- |
| `read_json(path, ...)` | Reads JSON files as a table, with a column per key. | `read_json_auto` |
| `read_ndjson(path, ...)` | Reads newline-delimited JSON files as a table, with a column per key. | `read_ndjson_auto` |
| `read_json_objects(path, ...)` | Reads each JSON value of the files into a `json` column. | `read_json_objects_auto` |
| `read_ndjson_objects(path, ...)` | Reads each line of newline-delimited JSON files into a `json` column. | |

`path` is a file path, a URL, a glob pattern or a list of them. All four functions take these parameters:

| Parameter | Type | Default | Description |
| :-- | :-- | :-- | :-- |
| `format` | `VARCHAR` | `auto` | The [layout](#format-settings) of the file: `auto`, `newline_delimited` (`nd`), `array` or `unstructured`. |
| `compression` | `VARCHAR` | `auto` | `auto`, `gzip`, `zstd` or `none`. `auto` decides by the file name. |
| `ignore_errors` | `BOOLEAN` | `false` | Turns values that do not convert, and lines that do not parse in newline-delimited files, into `NULL`. |
| `strict` | `BOOLEAN` | `false` | Refuses `NaN`, `Infinity` and trailing commas. |
| `utf8_validation` | `VARCHAR` | `strict` | What text that is not valid UTF-8 does: `strict` fails the query, `replace` turns each invalid byte into `?`, and `ignore` drops it. |
| `rendering` | `VARCHAR` | `duckdb` | How strings convert to the column types. With `postgres`, they are read with PostgreSQL's input functions, so `"on"` reads as `true` in a `BOOLEAN` column; see [Rendering](../../sql/statements/copy/index.md#rendering). |
| `filename` | `BOOLEAN` | `false` | Adds a `filename` column with the path of the file each row came from. |
| `hive_partitioning` | `BOOLEAN` | detected | Turns `key=value` folder names in the paths into columns. |
| `hive_types` | `STRUCT` | none | The types of the partition columns, such as `{'year': 'SMALLINT'}`. |
| `hive_types_autocast` | `BOOLEAN` | `true` | Gives partition columns the type their values fit. With `false`, they are text. |
| `union_by_name` | `BOOLEAN` | `false` | Finds the columns from every file. Without it, they come from the files the detection samples. |
| `allow_empty` | `BOOLEAN` | `false` | Returns no rows for a pattern that matches no file. |

`read_json` and `read_ndjson` also take these:

| Parameter | Type | Default | Description |
| :-- | :-- | :-- | :-- |
| `columns` | `STRUCT` | none | The keys to read and their types, such as `{id: 'INTEGER', name: 'TEXT'}`. Turns the detection off. |
| `auto_detect` | `BOOLEAN` | `true` | Finds the columns and types from the data. With `false`, `columns` is required. |
| `records` | `VARCHAR` | `auto` | `true` reads objects as records with a column per key, `false` reads each value into one `json` column, and `auto` decides from the data. |
| `array` | `BOOLEAN` | none | `true` is `format = 'array'`, `false` is `format = 'newline_delimited'`. |
| `sample_size` | `BIGINT` | `20480` | The number of records to find the types from. `-1` reads all of them. |
| `maximum_sample_files` | `BIGINT` | `32` | The number of files to find the types from. `-1` reads all of them. |
| `dateformat` | `VARCHAR` | ISO 8601 | The [format](../../sql/functions/dateformat.md) of dates in the file. `date_format` is another name. |
| `timestampformat` | `VARCHAR` | ISO 8601 | The [format](../../sql/functions/dateformat.md) of timestamps in the file. `timestamp_format` is another name. |
| `convert_strings_to_integers` | `BOOLEAN` | `false` | Gives `BIGINT` to keys whose values are all strings of digits, such as `"123"`. Strings with a leading zero, such as `"007"`, stay text. |
| `maximum_depth` | `BIGINT` | `-1` | How deep into nested objects the detection goes. Deeper values become `JSON`. `-1` has no limit. |
| `field_appearance_threshold` | `DOUBLE` | `0.1` | Between 0 and 1. An object whose keys appear, on average, in a smaller share of the records becomes a `MAP` column. |
| `map_inference_threshold` | `BIGINT` | `200` | An object with more keys than this, of similar types, becomes a `MAP` column. `-1` keeps such objects as composite types. |
| `geojson` | `BOOLEAN` | from the name | Reads the file as GeoJSON; see [GeoJSON](#geojson). |

## See also

- [JSON Functions](../../data_import_and_export/json/json_functions.md)
- [JSON Type](../../data_import_and_export/json/json_type.md)
- [`COPY`](../../sql/statements/copy/index.md)
- [Multiple Files](../../data_import_and_export/multiple_files/overview.md)
- [Parquet](parquet.md)
