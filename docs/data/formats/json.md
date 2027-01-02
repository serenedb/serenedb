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
title: "Import and query JSON files with SQL"
sidebar_label: JSON
description: "Query a JSON or NDJSON file with SELECT * FROM 'file.json', load it into a table with COPY and write results as JSON. Types are detected."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import useBaseUrl from "@docusaurus/useBaseUrl";

<a id="about-json"></a>

JSON is a text format for objects, which hold named values, and for arrays. People can read it and most systems can write it, so it is common for exchanging data, though it stores tables less efficiently than a columnar format such as [Parquet](parquet.md).

SereneDB reads JSON files as tables. It works out how the file is laid out, which keys become columns and what type each column has, so a `SELECT` over the file's path is all it takes. It reads newline-delimited JSON (NDJSON, JSON Lines), arrays of objects and files of concatenated JSON values, and it writes query results back as JSON with `COPY ... TO`.

<a id="examples"></a>
<a id="loading-json"></a>
<a id="the-read_json-function"></a>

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
    - a date such as `2024-01-31`, `31-01-2024` or `01-31-2024`, which becomes `DATE`
    - a time, which becomes `TIME`
    - a timestamp such as `2024-01-01 12:00:00.5`, which becomes `TIMESTAMP`
    - a timestamp with an offset or `Z`, such as `2024-01-01T12:00:00+05:00` or `2024-01-01T12:00:00.123Z`, which becomes `TIMESTAMP WITH TIME ZONE`
    - a UUID, which becomes `UUID`
- Arrays become lists, and objects become composite types.
- A key whose values have different types becomes `JSON`.

Here the third reading is a string, so the column is `JSON`:

<SqlLogicTest id="data/formats/json/mixed_types" />

SereneDB finds the types from the first 20,480 records, across at most 32 files. A key that is `null` in all of them gets the type `JSON`, which takes any value, or the type `NULL` when there are no other records. A later value that does not fit its column fails the query: raise `sample_size`, or set the columns yourself. Here `sample_size = 2` leaves out the third record:

<SqlLogicTest id="data/formats/json/sample_size" />

`sample_size = -1` finds the types from every record of the files it samples.

The same records show whether the day or the month comes first. Here the second date can only have the month first, so both are read that way:

<SqlLogicTest id="data/formats/json/month_first" />

When every sampled date fits both orders, the day comes first: `01-02-2024` alone is the 1st of February. Set [`dateformat`](#set-the-columns-yourself) for a file whose sample does not show the order.

### Set the columns yourself

`columns` names the keys to read and their types, and skips the detection. Keys that are not listed are not read:

<SqlLogicTest id="data/formats/json/columns" />

A key matches a column name in any case, and an exact match wins. A record without the key gets `NULL`. The names in `columns` follow the rules for identifiers: `{userId: 'BIGINT'}` reads the key `userId` into a column named `userid`, and `{"userId": 'BIGINT'}` keeps the case.

Dates and timestamps in another format need `dateformat` and `timestampformat`, written with the [format specifiers](../../reference/sql/functions/date-formatting.md) of `strptime`:

<SqlLogicTest id="data/formats/json/date_formats" />

<a id="format-newline_delimited"></a>

## File layouts {#format-settings}

`format` tells SereneDB how the JSON values follow each other in the file. With the default, `auto`, it works this out from the file:

| `format` | The file holds |
| :-- | :-- |
| `newline_delimited` (or `nd`) | one JSON value per line, as [NDJSON](https://github.com/ndjson/ndjson-spec) defines |
| `array` | one JSON array, whose elements are the records |
| `unstructured` | JSON values one after another, each of which may span several lines |

To try the layouts, download <a href={useBaseUrl("/files/docs/records.json")} download>`records.json`</a> (newline-delimited), <a href={useBaseUrl("/files/docs/records-in-array.json")} download>`records-in-array.json`</a> (an array) and <a href={useBaseUrl("/files/docs/unstructured.json")} download>`unstructured.json`</a> (unstructured). <a href={useBaseUrl("/files/docs/arrays.json")} download>`arrays.json`</a> holds JSON arrays that are not objects, and <a href={useBaseUrl("/files/docs/todos.json")} download>`todos.json`</a> a larger array of to-do items.

<a id="format-array"></a>

An array of objects, such as this `people.json`, reads like NDJSON:

```json
[
  {"id": 1, "name": "Ada"},
  {"id": 2, "name": "Bob"}
]
```

<SqlLogicTest id="data/formats/json/format_array" />

<a id="format-unstructured"></a>

In `people_pretty.json`, each object spans several lines. `auto` finds this layout too, and `format = 'unstructured'` names it:

```json
{
  "id": 1,
  "name": "Ada"
}
{
  "id": 2,
  "name": "Bob"
}
```

<SqlLogicTest id="data/formats/json/format_unstructured" />

A `format` that does not match the file fails, and the error suggests another:

<SqlLogicTest id="data/formats/json/format_error" />

<a id="records-options"></a>

`records` decides whether the values are records whose keys become columns. With the default, `auto`, objects are records, and other values, such as arrays or numbers, go into one column named `json`. Here each line is an array:

<SqlLogicTest id="data/formats/json/records_false" />

`records = true` reads each object as a record, as `auto` does, and fails on any other value. `records = false` puts each whole value into the `json` column, objects too. An object then becomes a composite value, whose fields a query reads with a dot:

<SqlLogicTest id="data/formats/json/records_false_objects" />

<a id="functions-for-reading-json-objects"></a>

`read_json_objects` returns each JSON value as it is in the file, in a `json` column of type `json`, and leaves the parsing to the query:

<SqlLogicTest id="data/formats/json/json_objects" />

## Many and compressed files

`read_json` reads a glob pattern, such as `'/data/logs/*.json'`, or a list of paths as one table, and a bare path can be a glob too. Keys from all the files become columns, and a file without a key gets `NULL` in that column. Here `day_2.json` has a `coupon` key that `day_1.json` lacks:

<SqlLogicTest id="data/formats/json/many_files" />

A query can name the `filename` column, the path of the file each row came from, without asking for it. `SELECT *` includes it only with `filename = true`. The parameters `hive_partitioning` and `union_by_name` work as for [many Parquet files](parquet.md#tips-for-reading-parquet-files); see [Multiple Files](../many-files.md).

For `.gz` and `.zst` files, automatic decompression requires a matching signature. To force a codec regardless of the name, set `file_compression` or its alias `compression`:

<SqlLogicTest id="data/formats/json/compressed" />

## Parsing rules

SereneDB reads standard JSON and accepts three more forms by default: the numbers `NaN`, `Infinity` and `-Infinity`, and a comma after the last element of an array or object. `lenient.json` holds all three:

```json
{"a": NaN, "b": [1, 2,], "c": -Infinity,}
```

<SqlLogicTest id="data/formats/json/lenient" />

`strict = true` refuses them:

<SqlLogicTest id="data/formats/json/strict" />

A parse error names the file, the line or the record, and the byte at which parsing stopped, counted from 1. A byte order mark at the start of a file is skipped, and at the start of any other value it fails with `byte order mark (BOM) is not supported`. Inside a string it is part of the text.

Values may nest to any depth. This `deep.json` holds one array nested 100,000 levels deep:

<SqlLogicTest id="data/formats/json/deep_nesting" />

A single value larger than 16 MiB can fail the query with an error that suggests raising `maximum_object_size`.

`ignore_errors = true` turns a value that does not convert to its column's type into `NULL`. In a newline-delimited file, it also turns a line that is not valid JSON into a row of `NULL`s. In this `broken.json`, the second line breaks off and the fourth has a string `id`:

```json
{"id": 1, "name": "Ada"}
{"id": 2, "name":
{"id": 3, "name": "Cy"}
{"id": "four", "name": "Dee"}
```

<SqlLogicTest id="data/formats/json/ignore_errors" />

In the other layouts, a parse error fails the query even with `ignore_errors`. SereneDB finds the layout from the start of the file: it skips a first line that starts with `{` but breaks off before its record ends, when the next line holds a record. Otherwise, name the layout with `format = 'newline_delimited'`.

## Filters while reading

SereneDB applies the conditions of the `WHERE` clause while it reads a JSON file, including conditions on nested fields. `EXPLAIN` shows them as a `Column Filter` of the scan:

<SqlLogicTest id="data/formats/json/filter_explain" />

A condition on a field of a nested object is applied the same way:

<SqlLogicTest id="data/formats/json/filter_nested" />

The other columns of a record are converted only when the record passes the filter. A value that does not convert therefore causes no error when its record is filtered out. In `readings.json` above, the third `reading` is `"n/a"`:

<SqlLogicTest id="data/formats/json/filter_skips_values" />

<a id="loading-with-the-copy-statement-using-format-json"></a>
<a id="parameters-2"></a>

## Load JSON into a table

`CREATE TABLE ... AS` creates a table with the columns and types SereneDB finds:

<SqlLogicTest id="data/formats/json/create_table" />

`COPY ... FROM` loads a JSON file into an existing table. Each key goes to the column of the same name in any case, keys without a column are skipped, and columns without a key get `NULL`. The file can be in any of the layouts above:

<SqlLogicTest id="data/formats/json/copy_from" />

`FORMAT json` selects the format for names that do not end in `.json`. `COPY ... FROM` takes the [parameters](#read-parameters) of `read_json` as options, such as `DATEFORMAT` or `STRICT`, except the ones for many files:

<SqlLogicTest id="data/formats/json/copy_from_option" />

`COPY ... FROM` finds the layout of the file as `read_json` does. `ARRAY true` names the array layout, and `ARRAY false` or `AUTO_DETECT false` the newline-delimited one, which then fails on a file in another layout.

`COPY ... FROM STDIN (FORMAT json)` loads JSON that the client sends, as with `psql`:

```bash
psql -h localhost -p 7890 -U postgres \
  -c "COPY purchases FROM STDIN (FORMAT json)" < events.json
```

In the local shell, `serenedb shell`, `read_json('/dev/stdin')` reads what a pipe sends:

```bash
cat events.json | serenedb shell -c "SELECT * FROM read_json('/dev/stdin')"
```

On standard input, `file_compression = 'auto'` recognizes gzip and zstd by their first bytes.

`INSERT INTO ... SELECT` adds the rows of a query to a table, so it can filter or change them on the way:

<SqlLogicTest id="data/formats/json/insert_select" />

<a id="writing-json"></a>

## Write JSON files

`COPY ... TO` a name that ends in `.json` writes one JSON object per row, one per line, with the column names as keys. That layout is [newline-delimited JSON](https://en.wikipedia.org/wiki/JSON_streaming#NDJSON):

<SqlLogicTest id="data/formats/json/copy_to" />

To build the objects of a file in SQL, such as nested documents, see [Create JSON in SQL](../../reference/sql/functions/json.md).

A table name in place of the query writes the whole table:

<SqlLogicTest id="data/formats/json/copy_table_to" />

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

`COPY ... FROM` loads the file back into a table:

<SqlLogicTest id="data/formats/json/copy_from_array" />

Values are written as follows:

- Numbers are written as JSON numbers, a `numeric` with all digits of its scale, and booleans as `true` and `false`.
- `NaN`, `Infinity` and `-Infinity` are written as strings, because JSON has no such numbers. A column with them reads back as a float when the query [sets the columns](#set-the-columns-yourself).
- `NULL` is written as `null`, with its key kept.
- Lists and arrays become JSON arrays, and composite values become objects.
- `json` and `jsonb` values are written as JSON.
- Values of the date and time types, UUIDs, network addresses and the types of the system catalogs, such as `regclass`, are written as strings.
- A `bytea` is written as a string in which `\x` and two digits stand for a byte that isn't printable, such as `\x00\xFFab`, and reads back the same. PostgreSQL's `to_json` writes this value as `\x00ff6162`: read a file with such values with [`rendering = 'postgres'`](#read-parameters).

`DATEFORMAT` and `TIMESTAMPFORMAT` set how dates and timestamps are written:

<SqlLogicTest id="data/formats/json/copy_to_formats" />

A name that ends in `.json.gz` or `.json.zst` writes a compressed file, and `COMPRESSION` sets the codec for any name. `COPY ... TO STDOUT (FORMAT json)` sends the JSON to the client.

### Write options

`COPY ... TO` takes these options for JSON files, beside the [options of every format](../../reference/sql/statements/copy.md#copy--to-options) such as `PARTITION_BY`:

| Option | Default | Description |
| :-- | :-- | :-- |
| `ARRAY` | `false` | Writes one JSON array of the rows. Without it, each row is a line of its own. `ARRAY` alone means `ARRAY true`. |
| `COMPRESSION` | from the name | `gzip`, `zstd` or `none`. A name ending in `.gz` or `.zst` selects `gzip` or `zstd`. |
| `COMPRESSION_LEVEL` | `6` for `gzip`, `3` for `zstd` | The level of the codec: 0 to 9 for `gzip`, -131072 to 22 for `zstd`. |
| `DATEFORMAT` | `YYYY-MM-DD` | The [format](../../reference/sql/functions/date-formatting.md) of dates. |
| `TIMESTAMPFORMAT` | `YYYY-MM-DD HH:MM:SS` | The [format](../../reference/sql/functions/date-formatting.md) of timestamps. |
| `ENCODING` | `UTF8` | The character encoding of the file; see [Encoding](../../reference/sql/statements/copy.md#encoding). |

An option that does not apply to JSON, such as `HEADER`, fails with `Unknown option for COPY ... TO ... (FORMAT JSON)`.

### Export a whole database

`EXPORT DATABASE` with `FORMAT json` writes each table of a database to a JSON file in a folder. Beside the files it writes `schema.sql`, which creates the tables, and `load.sql`, which loads the files into them. `IMPORT DATABASE` runs both on a folder:

<SqlLogicTest id="data/formats/json/export_database" />

See [`EXPORT DATABASE` and `IMPORT DATABASE`](../../reference/sql/statements/export-import-database.md).

## GeoJSON

`read_json` recognizes features in `.geojson` and `.geojsonl` files even with an additional `.gz` or `.zst` suffix. Pass `geojson=false` to read the original JSON structure.

`FORMAT geojson` writes a GeoJSON `FeatureCollection` with one feature per row, and `FORMAT geojsonl` writes one feature per line. The `GEOMETRY` column becomes the feature's geometry, a column named `id` its `id`, and the other columns its properties. Reading a `.geojson` or `.geojsonl` file gives a `geometry` column, the `id` and a column per property:

<SqlLogicTest id="data/formats/json/geojson" />

These options shape the features:

- `GEOMETRY_COLUMN` names the geometry column when the rows have more than one. The other `GEOMETRY` columns are written as properties. `GEOMETRY_COLUMN NULL` writes features without a geometry.
- `ID_COLUMN` names the column that holds the feature id, and `ID_COLUMN NULL` writes no id.
- `BBOX true` adds the bounding box of each geometry.

A `COPY` whose rows have no `GEOMETRY` column fails with an error that suggests `GEOMETRY_COLUMN NULL`. `read_json` takes `geojson = true` to read other names as GeoJSON, and `geojson = false` to read a `.geojson` file as plain JSON.

<a id="json-data-type"></a>
<a id="retrieving-json-data"></a>

## Query JSON values {#indexing}

A column of type `json` holds JSON as it is in the file. `->` takes a key or an array position and returns `json`, and `->>` returns the value as text. Positions in a JSON array count from 0:

<SqlLogicTest id="data/formats/json/query_values" />

The same key read as a list counts from 1, as every SQL array does:

<SqlLogicTest id="data/formats/json/query_list" />

A table column of type `json` holds the same values. Square brackets take a key or a position, as `->` does, and a negative position counts from the end. `#>` and `#>>` take a path of keys and positions, and return `json` and text:

<SqlLogicTest id="data/formats/json/json_column" />

<a id="keys-with-special-characters"></a>

`->` and `->>` take a key as it is written, so a key with characters such as `.` or `[` needs no escaping:

<SqlLogicTest id="data/formats/json/json_special_keys" />

<a id="jsonpath-and-json-pointer-syntax"></a>

A path after `->` matches no key and returns `NULL`. `json_value` finds a value by a [JSONPath](https://goessner.net/articles/JsonPath/), such as `$.species[0]`, or by a [JSON Pointer](https://datatracker.ietf.org/doc/html/rfc6901), such as `/species/0`. A JSONPath counts from the end with `#-1`. On text, `json_extract` and `json_extract_string` take a JSONPath with the wildcard `*` and return a list:

<SqlLogicTest id="data/formats/json/json_path" />

A path only looks values up, and a filter expression such as `[?(@ == "duck")]` fails: SQL does the rest. It is best to choose one of the two path syntaxes and use it everywhere in an application.

<a id="equality-comparison"></a>

Comparisons and sorting of `json` values use their text. Values that differ in spacing, number format or key order are not equal, and `9` sorts after `10`:

<SqlLogicTest id="data/formats/json/json_equality" />

[JSON Functions](../../reference/sql/functions/json.md) lists the operators and functions that extract, build and transform JSON, and [JSON Type](../../reference/sql/types/json.md) describes the `json` type.

<a id="parameters"></a>
<a id="parameters-1"></a>
<a id="functions-for-reading-json-as-a-table"></a>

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
| `file_compression` | `VARCHAR` | `auto` | With `auto`, decompress a `.gz` or `.zst` file if its signature matches the suffix. `gzip` and `zstd` force a codec. `none` reads the original bytes. |
| `compression` | `VARCHAR` | `auto` | Alias for `file_compression`. Both values must agree. `auto_detect` and `uncompressed` are other names for `auto` and `none`. |
| `maximum_object_size` | `UINTEGER` | `16777216` | The size in bytes up to which a single JSON value always reads. A larger value can fail the query. A setting below the default keeps the default. |
| `ignore_errors` | `BOOLEAN` | `false` | Turns values that do not convert, and lines that do not parse in newline-delimited files, into `NULL`. |
| `strict` | `BOOLEAN` | `false` | Refuses `NaN`, `Infinity` and trailing commas. |
| `utf8_validation` | `VARCHAR` | `strict` | What text that is not valid UTF-8 does: `strict` fails the query, `replace` turns each invalid byte sequence into `?`, and `ignore` drops it. |
| `rendering` | `VARCHAR` | `duckdb` | How values convert to the column types. With `postgres`, a value for a column that is not text, a list, a struct or a map is read with the PostgreSQL input function of the column's type, so `"on"` reads as `true` in a `BOOLEAN` column and `1.5` fails in an `INTEGER` one. Lists, structs and maps still need JSON arrays and objects; see [Rendering](../../reference/sql/statements/copy.md#rendering). |
| `filename` | `BOOLEAN` | `false` | Adds the `filename` column, the path of the file each row came from, to `SELECT *`. A query can name the column without it. |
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
| `dateformat` | `VARCHAR` | ISO 8601 | The [format](../../reference/sql/functions/date-formatting.md) of dates in the file. `date_format` is another name. |
| `timestampformat` | `VARCHAR` | ISO 8601 | The [format](../../reference/sql/functions/date-formatting.md) of timestamps in the file. `timestamp_format` is another name. |
| `convert_strings_to_integers` | `BOOLEAN` | `false` | Gives `BIGINT` to keys whose values are all strings of digits, such as `"123"`. Strings with a leading zero, such as `"007"`, stay text. |
| `maximum_depth` | `BIGINT` | `-1` | How deep into nested objects the detection goes. Deeper values become `JSON`. `-1` has no limit. |
| `field_appearance_threshold` | `DOUBLE` | `0.1` | Between 0 and 1. An object whose keys appear, on average, in a smaller share of the records becomes a `MAP` column. The map's value type merges the types of the values: integers give `BIGINT`, integers mixed with fractional numbers `DOUBLE`, and values of different kinds `JSON`. |
| `map_inference_threshold` | `BIGINT` | `200` | An object with more keys than this, of similar types, becomes a `MAP` column. `-1` keeps such objects as composite types. |
| `geojson` | `BOOLEAN` | from the name | Reads the file as GeoJSON; see [GeoJSON](#geojson). |

## See also

- [JSON Functions](../../reference/sql/functions/json.md)
- [JSON Type](../../reference/sql/types/json.md)
- [Create JSON in SQL](../../reference/sql/functions/json.md)
- [`COPY`](../../reference/sql/statements/copy.md)
- [Multiple Files](../many-files.md)
- [Parquet](parquet.md)
