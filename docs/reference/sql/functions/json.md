---
redirect_from:
    - /docs/data_import_and_export/json/creating_json
    - /docs/data_import_and_export/json/json_functions
    - /docs/data_import_and_export/json/sql_to_and_from_json
title: "JSON functions: extract, build, export JSON"
sidebar_label: JSON functions
description: Read values out of JSON, build JSON from SQL values and rows, turn JSON into rows or nested types, and write query results as JSON files.
sidebar_position: 14
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

This page lists the operators and functions that read, build and transform [`JSON` values](../types/json.md).

## JSON Extraction Functions

The `->` and `->>` operators read one member of a `JSON` value. Give them a member **name** for an object or an integer **index** for an array. `json_extract` and `json_extract_string` are their function forms. These four don't read `$.` JSONPath or `/` JSON Pointer locations on a `JSON` value: use `json_value` for that. The operators need their left side to be of the `JSON` type.

| Function                                  | Alias                    | Operator | Description                                                                                                                                                  |
| :---------------------------------------- | :----------------------- | :------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `json_exists(json, path)`                 |                          |          | `true` when `path` leads to a value in `json`, `false` otherwise. |
| `json_extract(json, key_or_index)`        |                          | `->`     | The member with the given name, or the array element at the given index, as `JSON`. A `LIST` of keys returns a `LIST` of `JSON` values. |
| `json_extract_string(json, key_or_index)` |                          | `->>`    | Like `->`, with the result as `VARCHAR`. |
| `json_value(json, path)`                  |                          |          | The scalar at a [JSON Pointer](https://datatracker.ietf.org/doc/html/rfc6901) or JSONPath (`$.…`) `path`, or `NULL` when the value there is an array or object. |

`->` and `->>` apply before a comparison, `IN` or `IS NULL`, and after a cast (see [operator precedence](../expressions/operators.md#operator-precedence)). A comparison with the extracted value needs no parentheses, a cast of it does:

<SqlLogicTest id="reference/sql/functions/json/example_001" />

<DocCallout type="attention">
Array positions in JSON [start at 0](../../../data/formats/json.md#indexing).
</DocCallout>

The examples below read from this table:

<SqlLogicTest id="reference/sql/functions/json/example_002" />

`json_extract` and `->` return the same `JSON` value:

<SqlLogicTest id="reference/sql/functions/json/example_003" />

<SqlLogicTest id="reference/sql/functions/json/example_004" />

`->>` returns the member as `VARCHAR`:

<SqlLogicTest id="reference/sql/functions/json/example_005" />

The operators can follow each other. Here the first one returns a nested array as `JSON`:

<SqlLogicTest id="reference/sql/functions/json/example_006" />

An integer reads an array element, [counting from 0](../../../data/formats/json.md#indexing). A negative index counts back from the last element:

<SqlLogicTest id="reference/sql/functions/json/example_007" />

<SqlLogicTest id="reference/sql/functions/json/example_008" />

<SqlLogicTest id="reference/sql/functions/json/example_009" />

`json_extract_string` does what `->>` does:

<SqlLogicTest id="reference/sql/functions/json/example_010" />

`json_value` takes a location, written as JSONPath (`$.…`) or as a JSON Pointer (`/…`):

<SqlLogicTest id="reference/sql/functions/json/example_011" />

<SqlLogicTest id="reference/sql/functions/json/example_012" />

<SqlLogicTest id="reference/sql/functions/json/example_013" />

When the input is a `VARCHAR`, `json_extract` also takes a JSONPath:

<SqlLogicTest id="reference/sql/functions/json/example_014" />

A chain of operators such as `doc->'user'->>'id'` reads the document once if all its keys are constants, just like `json_extract_path_text(doc, 'user', 'id')`.

Each `json_extract` call reads the document again, so asking for several values one call at a time repeats the work:

<SqlLogicTest id="reference/sql/functions/json/example_015" />

A `LIST` of keys reads all of them in one call, which is faster and takes less memory:

<SqlLogicTest id="reference/sql/functions/json/example_016" />

## JSON Scalar Functions

These scalar functions describe a JSON value. Every function except `json_valid(json)` fails on invalid JSON.

`json_contains` and `json_merge_patch_diff` [compare JSON numbers](../types/json.md#compare-json-values) exactly. Changing a field from `1.20` to `1.2` leaves the patch empty. Changing it from `9007199254740992.0` to `9007199254740993.0` puts the new value in the patch.

When a comparison in `json_contains` or `json_merge_patch_diff` exceeds the available stack, the query fails with `stack depth limit exceeded`. You can continue using the same session.

A function that takes a path reads only the keys along that path. It returns the value found there as written, minus the white space outside strings: a number keeps its text, so `1.50` stays `1.50`. An error elsewhere in the document, or inside the returned value, is not reported. Wildcards and `..` return their matches in the order of the document. After `SET json_strict_paths = true`, the function checks the whole document first:

<SqlLogicTest id="reference/sql/functions/json/example_056" />

A location in a document can be written as a [JSON Pointer](https://datatracker.ietf.org/doc/html/rfc6901) or as JSONPath.

| Function                                    | Description                                                                                                                                                                                                                                                                       |
| :------------------------------------------ | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `json_array_length(json[, path])`           | The number of elements of the array `json`, or of the array at `path`. A value that isn't an array gives `0`, and a `LIST` of paths gives a `LIST` of lengths. |
| `json_contains(json_haystack, json_needle)` | `true` when `json_needle` occurs somewhere in `json_haystack`. Both are `JSON`; `json_needle` may also be a number, or a string written with its double quotes. |
| `json_keys(json[, path])`                   | The keys of the object `json`, or of the object at `path`, as a `LIST` of `VARCHAR`. A `LIST` of paths gives a `LIST` of such lists. |
| `json_structure(json)`                      | The shape of `json`, with the type of each value. Where the types don't agree, such as in an array of mixed values, the shape is `JSON`. |
| `json_type(json[, path])`                   | The type of `json`, or of the value at `path`: one of `ARRAY`, `BIGINT`, `BOOLEAN`, `DOUBLE`, `OBJECT`, `UBIGINT`, `VARCHAR` and `NULL`. A `LIST` of paths gives a `LIST` of types. |
| `json_valid(json)`                          | Whether `json` is valid JSON. |
| `json(json)`                                | `json` parsed and written back without extra white space. |

A JSON Pointer separates the steps with `/`. This one reads element 0 of the array under `mercury`:

<SqlLogicTest id="reference/sql/functions/json/example_017" />

JSONPath starts with `$`, separates the steps with `.`, and reads array elements with `[i]`. The same location in JSONPath:

<SqlLogicTest id="reference/sql/functions/json/example_018" />

As with the operators, array elements count from [0](../../../data/formats/json.md#indexing).

JSONPath can also count from the end of an array with `#-n`:

<SqlLogicTest id="reference/sql/functions/json/example_019" />

A key that holds a `.` or another special character goes in double quotes:

<SqlLogicTest id="reference/sql/functions/json/example_020" />

More examples, on a table with one document:

<SqlLogicTest id="reference/sql/functions/json/example_021" />

<SqlLogicTest id="reference/sql/functions/json/example_022" />

The dot syntax of `STRUCT` values reads the members of a `JSON` value too, with the same result as `->`:

<SqlLogicTest id="reference/sql/functions/json/example_023" />

<SqlLogicTest id="reference/sql/functions/json/example_024" />

<SqlLogicTest id="reference/sql/functions/json/example_025" />

<SqlLogicTest id="reference/sql/functions/json/example_026" />

<SqlLogicTest id="reference/sql/functions/json/example_027" />

<SqlLogicTest id="reference/sql/functions/json/example_028" />

<SqlLogicTest id="reference/sql/functions/json/example_029" />

<SqlLogicTest id="reference/sql/functions/json/example_030" />

<SqlLogicTest id="reference/sql/functions/json/example_031" />

<SqlLogicTest id="reference/sql/functions/json/example_032" />

<SqlLogicTest id="reference/sql/functions/json/example_033" />

<SqlLogicTest id="reference/sql/functions/json/example_034" />

<SqlLogicTest id="reference/sql/functions/json/example_035" />

<SqlLogicTest id="reference/sql/functions/json/example_036" />

<SqlLogicTest id="reference/sql/functions/json/example_037" />

<SqlLogicTest id="reference/sql/functions/json/example_038" />

## Functions that create JSON {#json-creation-functions}

Each of these functions returns a [`JSON`](../types/json.md) value:

| Function | Result |
|---|---|
| `to_json(value)` | The JSON form of any value. `to_jsonb` and `json_quote` do the same. |
| `array_to_json(list)` | The same as `to_json`, for lists and arrays only. |
| `row_to_json(struct)` | The same as `to_json`, for rows and `STRUCT` values only. |
| `json_object(key, value, ...)` | An object from pairs of keys and values. `json_build_object` does the same. |
| `json_array(value, ...)` | An array of the arguments. `json_build_array` does the same. |
| `json_agg(value)` | An array with a value from each row. |
| `json_object_agg(key, value)` | An object with a key and a value from each row. |
| `json_merge_patch(json, json, ...)` | One document made from several. |

PostgreSQL's `jsonb_build_object` and `jsonb_agg` don't exist in SereneDB, where [`JSON` and `JSONB` are the same type](../types/json.md#json-vs-jsonb). The SQL-standard form `json_object('id' VALUE 7)` isn't supported either.

### Convert a value to JSON with to_json {#to-json}

`to_json` gives each SQL type its JSON form. A list becomes an array, and a `STRUCT` or a `MAP` becomes an object:

<SqlLogicTest id="reference/sql/functions/json/to_json" />

Text becomes a JSON string, even when it holds JSON. Cast such text to `JSON` to keep its structure:

<SqlLogicTest id="reference/sql/functions/json/text_or_json" />

`to_json(NULL)` is SQL `NULL`. Inside an object or an array, a `NULL` becomes the JSON value `null`.

The name of a table or of a subquery stands for its whole row, as in `to_json(orders)`, which turns each row into an object. `to_json(orders.*)` is the same:

<SqlLogicTest id="reference/sql/functions/json/rows" />

Where an outer join finds no row of `orders`, `to_json(orders)` is `NULL`.

### Build a JSON object with json_object {#json-object}

`json_object` takes keys and values in turn. A value can be of any type, and another JSON function can make it a nested object or array:

<SqlLogicTest id="reference/sql/functions/json/json_object" />

To leave out the keys without a value, pass the result to `json_strip_nulls`. It keeps the nulls of an array. With `true` as its second argument it leaves those out too: `json_strip_nulls('[1, null]'::JSON, true)` is `[1]`.

Each key is text. Cast a key of another type, which PostgreSQL's `json_build_object` converts by itself:

<SqlLogicTest id="reference/sql/functions/json/object_keys" />

A key without a value fails with `json_object() requires an even number of arguments`, and a `NULL` key fails with `JSON key cannot be NULL`. When a key appears twice, the object holds both.

Two arrays of text, one with the keys and one with the values, also make an object. Both need a cast, as in `json_object('{id,name}'::TEXT[], '{7,Ana}'::TEXT[])`.

### Build a JSON array with json_array {#json-array}

`json_array` makes one array from values of different types:

<SqlLogicTest id="reference/sql/functions/json/json_array" />

### Combine rows into one JSON document {#json-agg}

`json_agg` collects a value from each row of a group. This query returns one document per customer, with the customer's orders in an array:

<SqlLogicTest id="reference/sql/functions/json/json_agg" />

`json_object_agg` makes an object with one key per row:

<SqlLogicTest id="reference/sql/functions/json/json_object_agg" />

Both return `NULL` for a query without rows. [JSON aggregate functions](#json-aggregate-functions) lists their variants, which skip `NULL` values or refuse repeated keys.

### Merge JSON documents with json_merge_patch {#merge-json}

`json_merge_patch` applies the second document to the first, as [JSON Merge Patch](https://datatracker.ietf.org/doc/html/rfc7396) defines it. A key of the second document is added or replaces the same key of the first, and `null` removes the key:

<SqlLogicTest id="reference/sql/functions/json/merge_patch" />

Nested objects merge the same way. With more than two documents, the function applies them one after the other.

## JSON Aggregate Functions

Nine aggregate functions build JSON from a group of rows.

| Function                                    | Description                                                            |
| :------------------------------------------ | :--------------------------------------------------------------------- |
| `json_group_array(any)`                     | An array with every value of `any` in the group. |
| `json_group_object(key, value)`             | An object with every `key` and `value` pair in the group. |
| `json_group_structure(json)`                | The `json_structure` of all `json` values of the group, combined into one. |
| `json_agg(any)`                             | An array with every value of `any` in the group, written as PostgreSQL writes it, or `NULL` for a group without rows. |
| `json_agg_strict(any)`                      | Like `json_agg`, without the `NULL` values. |
| `json_object_agg(key, value)`               | An object with every `key` and `value` pair in the group, written as PostgreSQL writes it. A `NULL` key is an error. |
| `json_object_agg_strict(key, value)`        | Like `json_object_agg`, without the pairs whose `value` is `NULL`. |
| `json_object_agg_unique(key, value)`        | Like `json_object_agg`, but a repeated `key` is an error. |
| `json_object_agg_unique_strict(key, value)` | Like `json_object_agg_unique`, without the pairs whose `value` is `NULL`. |

The `json_agg` and `json_object_agg` functions take `DISTINCT`, `FILTER` and `ORDER BY` like any other aggregate, as in `json_agg(x ORDER BY x DESC)`.

Examples:

<SqlLogicTest id="reference/sql/functions/json/example_039" />

<SqlLogicTest id="reference/sql/functions/json/example_040" />

<SqlLogicTest id="reference/sql/functions/json/example_041" />

<SqlLogicTest id="reference/sql/functions/json/example_042" />

<SqlLogicTest id="reference/sql/functions/json/example_043" />

## Transforming JSON to Nested Types

Reading many values one at a time is slow. These functions read a whole document at once and return it as `LIST` and `STRUCT` values.

| Function                                 | Description                                                            |
| :--------------------------------------- | :--------------------------------------------------------------------- |
| `json_transform(json, structure)`        | Returns `json` in the shape and types that `structure` gives. |
| `from_json(json, structure)`             | Alias for `json_transform`.                                            |
| `json_transform_strict(json, structure)` | Like `json_transform`, but a value that doesn't convert to its type is an error. |
| `from_json_strict(json, structure)`      | Alias for `json_transform_strict`.                                     |

`structure` is JSON in the form that `json_structure` returns. Edit it to pick the members and types you want. It can name fewer members than the document has, and it can name more: a member missing from the document becomes `NULL`. Without the strict form, a value that doesn't convert to its type also becomes `NULL`.

Examples:

<SqlLogicTest id="reference/sql/functions/json/example_044" />

<SqlLogicTest id="reference/sql/functions/json/example_045" />

<SqlLogicTest id="reference/sql/functions/json/example_046" />

<SqlLogicTest id="reference/sql/functions/json/example_047" />

## JSON Table Functions

Two table functions turn a JSON value into rows. They work like [SQLite's functions of the same names](https://www.sqlite.org/json1.html#jeach) and return the same columns.

| Function                 | Description                                                                                  |
| :----------------------- | :------------------------------------------------------------------------------------------- |
| `json_each(json[ ,path]` | One row for each element of the top-level array or object. |
| `json_tree(json[ ,path]` | One row for each element at any depth, in depth-first order: each element comes right before the elements inside it. |

For a value that is neither an array nor an object, the function returns that value itself. With `path`, the walk starts at the value at `path` instead of at the top.

Both return these columns:

| Field     | Type               | Description                                 |
| :-------- | :----------------- | :------------------------------------------ |
| `key`     | `VARCHAR`          | The member name or array index of the element within its parent |
| `value`   | `JSON`             | The element |
| `type`    | `VARCHAR`          | The element's type, as `json_type` gives it |
| `atom`    | `JSON`             | The element's scalar value, as `json_value` gives it |
| `id`      | `UBIGINT`          | A number for the element, in the order of the document |
| `parent`  | `UBIGINT`          | The `id` of the parent element |
| `fullkey` | `VARCHAR`          | The JSON path of the element |
| `path`    | `VARCHAR`          | The JSON path of the parent element |
| `json`    | `JSON` (Virtual)   | The `json` argument |
| `root`    | `TEXT` (Virtual)   | The `path` argument |
| `rowid`   | `BIGINT` (Virtual) | The row number |

Virtual columns appear only when the query names them. Since `json_each` and `json_tree` can read columns of tables listed before them in the same `FROM` clause, they work as [_lateral joins_](../select/joins.md#lateral-joins).

Examples:

<SqlLogicTest id="reference/sql/functions/json/example_048" />

<SqlLogicTest id="reference/sql/functions/json/example_049" />

<SqlLogicTest id="reference/sql/functions/json/example_050" />

<SqlLogicTest id="reference/sql/functions/json/example_051" />

## JSON Set-Returning Functions

These functions return one row per element of a JSON array or per member of a JSON object.

| Function                         | Columns                 | Description                                                                                            |
| :------------------------------- | :---------------------- | :----------------------------------------------------------------------------------------------------- |
| `json_array_elements(json)`      | `value JSON`            | One row per element of the top-level array.                                                            |
| `json_array_elements_text(json)` | `value TEXT`            | Like `json_array_elements`, as text: a string without its quotes and escapes, a JSON `null` as `NULL`. |
| `json_each_text(json)`           | `key TEXT, value TEXT`  | One row per member of the top-level object, the value as text like in `json_array_elements_text`.      |
| `json_object_keys(json)`         | `json_object_keys TEXT` | One row per key of the top-level object.                                                               |

Elements and members come in the order of the input, and a repeated key gives a row per occurrence. `json_array_elements` returns each element with the spacing it has in the input. A `NULL` input returns no rows. An array where an object is expected, an object where an array is expected, or a scalar is an error. In the select list, these functions return a row per element as well; `json_each_text` then returns each row as a record.

Examples:

<SqlLogicTest id="reference/sql/functions/json/example_052" />

<SqlLogicTest id="reference/sql/functions/json/example_053" />

## JSON Record Functions

These functions turn JSON objects into rows.

| Function                                                  | Description                                                                                                                                                  |
| :-------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `json_populate_record(base, json[, use_json_as_text])`    | A value of the composite type of `base` built from the top-level object. Members missing from `json` take their values from `base`.                         |
| `json_populate_recordset(base, json[, use_json_as_text])` | One row of the composite type of `base` per object of the top-level array, missing members taken from `base`.                                               |

A column takes the member of the same name, matched case-sensitively; when the object repeats a name, its last member counts. A missing member takes the value of `base`, also inside a nested object, whose missing members come from the composite value of `base` in that column. Without a value in `base` it gives `NULL`, and so does a JSON `null`. A JSON string is converted to the column type from its text without quotes and escapes, any other value from its JSON text, so a `TEXT` column takes a nested array or object as JSON text and a `JSON` column takes the value as JSON. An array column takes a JSON array, a composite column takes a JSON object, and either also takes a string in the type's text form. A value that does not convert to its column type is an error, and so is a value that a domain does not allow; values taken from `base` are not checked again. `use_json_as_text` is accepted and has no effect.

For a `NULL` input, `json_populate_record` returns `base` and `json_populate_recordset` returns no rows. Both also work in the select list, where they return records.

Example:

<SqlLogicTest id="reference/sql/functions/json/example_055" />

## SQL to and from JSON

These functions turn a `SELECT` statement into a JSON description of it, turn that JSON back into SQL text, and run it.

| Function                                                                                                               | Type   | Description                                                                                                            |
| :--------------------------------------------------------------------------------------------------------------------- | :----- | :--------------------------------------------------------------------------------------------------------------------- |
| `json_deserialize_sql(json)`                                                                                           | Scalar | Turns the JSON of one or more statements back into SQL text. |
| `json_execute_serialized_sql(varchar)`                                                                                 | Table  | Runs the statement described by the JSON and returns its rows. |
| `json_serialize_sql(varchar, skip_default := boolean, skip_empty := boolean, skip_null := boolean, format := boolean)` | Scalar | Turns one or more `SELECT` statements, separated by `;`, into JSON. |
| `PRAGMA json_execute_serialized_sql(varchar)`                                                                          | Pragma | The `PRAGMA` form of `json_execute_serialized_sql`. |

`json_serialize_sql` has four optional parameters that shape its output. `skip_default`, `skip_empty` and `skip_null` leave out the fields that hold a default value, an empty value or `null`. `format` writes the JSON over several indented lines. A statement other than `SELECT` gives an object with `"error":true` and the message `Only SELECT statements can be serialized to json!`.

`json_execute_serialized_sql` runs one statement per call. JSON that holds several statements fails with `json_execute_serialized_sql expects exactly one statement`. Inside a transaction, the statement sees the changes the transaction has made so far. The `PRAGMA` form takes the JSON as a constant string or as an expression, such as `PRAGMA json_execute_serialized_sql(json_serialize_sql('SELECT 1'))`.

The JSON keeps the meaning of a statement and drops its shorthand, such as `FROM x SELECT ...`. A statement passed through `json_deserialize_sql(json_serialize_sql(...))` can come back written differently, and it returns the same rows.

### Examples

A single statement:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_001" />

Two statements, without the empty and `null` fields:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_002" />

Also without the fields that hold a default value, such as `"distinct":false`:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_003" />

SQL that doesn't parse gives an object with `"error":true`, the [SQLSTATE](../../error-codes.md) of the error in `error_type`, the parser's message, and the place in the SQL that is wrong, as its `position`, counted from 0, and its `length`:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_004" />

Back from JSON to SQL:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_005" />

The `FROM`-first shorthand comes back in the usual order:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_006" />

Running the statement:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_007" />

Running the JSON of SQL that didn't parse fails with the parser's message:

<SqlLogicTest id="reference/sql/functions/json/sql_to_json_008" />

## Create a JSON file from a query {#json-file}

To create a JSON file, write the result of a query with `COPY ... TO` and a name that ends in `.json`:

<SqlLogicTest id="reference/sql/functions/json/json_file" />

The file holds one object per row, with the column names as keys:

```json
{"id":1,"customer":"Ana","amount":19.95}
{"id":2,"customer":"Ben","amount":45.25}
{"id":3,"customer":"Ana","amount":12.39}
```

A JSON column becomes nested JSON in the file. With `ARRAY true`, the file holds one array of all rows:

<SqlLogicTest id="reference/sql/functions/json/nested_file" />

```json
[
	{"customer":"Ana","orders":[{"id":1,"amount":19.95},{"id":3,"amount":12.39}]},
	{"customer":"Ben","orders":[{"id":2,"amount":45.25}]}
]
```

A query can also build each document itself, with the [functions that create JSON](#json-creation-functions). These CSV options write such documents as they are, one per line:

<SqlLogicTest id="reference/sql/functions/json/documents_file" />

```json
{"customer":"Ana","total":32.34}
{"customer":"Ben","total":45.25}
```

`COPY` writes the file on the server, which takes a superuser or a member of [`pg_write_server_files`](../../../operate/security/privileges.md#server-files-and-urls). The psql command `\copy` writes it on your own computer and needs no such role:

```text
\copy orders TO 'orders.json' (FORMAT json)
```

[Write JSON files](../../../data/formats/json.md#write-json-files) describes the options, such as compression and date formats.

## See also

- [JSON and JSONB data types](../types/json.md): which values are valid, and how they compare and cast.
- [JSON files](../../../data/formats/json.md): read, load and write JSON files.
