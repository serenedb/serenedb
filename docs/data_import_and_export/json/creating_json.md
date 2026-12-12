---
title: "Create JSON in SQL: to_jsonb, json_object and JSON files"
sidebar_label: Creating JSON
description: "Create a JSON file from a query with COPY, and build JSON values and nested documents in SQL with to_json, json_object and json_agg."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

To create a JSON file, write the result of a query with `COPY ... TO` and a name that ends in `.json`:

<SqlLogicTest id="data_import_and_export/json/creating_json/json_file" />

The file holds one object per row, with the column names as keys:

```json
{"id":1,"customer":"Ana","amount":19.95}
{"id":2,"customer":"Ben","amount":45.25}
{"id":3,"customer":"Ana","amount":12.39}
```

To create JSON values inside a query, use functions such as `to_json` and `json_object`. Here, `to_json` takes the table's name and turns each row into an object:

<SqlLogicTest id="data_import_and_export/json/creating_json/rows" />

## Create a JSON file from a query {#json-file}

A JSON column becomes nested JSON in the file. With `ARRAY true`, the file holds one array of all rows:

<SqlLogicTest id="data_import_and_export/json/creating_json/nested_file" />

```json
[
	{"customer":"Ana","orders":[{"id":1,"amount":19.95},{"id":3,"amount":12.39}]},
	{"customer":"Ben","orders":[{"id":2,"amount":45.25}]}
]
```

A query can also build each document itself, with the functions below. These CSV options write such documents as they are, one per line:

<SqlLogicTest id="data_import_and_export/json/creating_json/documents_file" />

```json
{"customer":"Ana","total":32.34}
{"customer":"Ben","total":45.25}
```

`COPY` writes the file on the server, which takes a superuser or a member of [`pg_write_server_files`](../../operate/security/privileges.md#server-files-and-urls). The psql command `\copy` writes it on your own computer and needs no such role:

```text
\copy orders TO 'orders.json' (FORMAT json)
```

[Write JSON files](../../data/formats/json.md#write-json-files) describes the options, such as compression and date formats.

## Functions that create JSON {#json-creation-functions}

All of these functions return a value of the type [`JSON`](../../reference/sql/types/json.md):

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

PostgreSQL's `jsonb_build_object` and `jsonb_agg` don't exist in SereneDB, where [`JSON` and `JSONB` are the same type](../../reference/sql/types/json.md#json-vs-jsonb). The SQL-standard form `json_object('id' VALUE 7)` isn't supported either.

## Convert a value to JSON with to_json {#to-json}

`to_json` gives each SQL type its JSON form. A list becomes an array, and a `STRUCT` or a `MAP` becomes an object:

<SqlLogicTest id="data_import_and_export/json/creating_json/to_json" />

Text becomes a JSON string, even when it holds JSON. Cast such text to `JSON` to keep its structure:

<SqlLogicTest id="data_import_and_export/json/creating_json/text_or_json" />

`to_json(NULL)` is SQL `NULL`. Inside an object or an array, a `NULL` becomes the JSON value `null`.

The name of a table or of a subquery stands for its whole row, as in `to_json(orders)`. PostgreSQL also accepts `to_json(orders.*)`, which fails in SereneDB with `STAR expression is only allowed as the root element of an expression`.

## Build a JSON object with json_object {#json-object}

`json_object` takes keys and values in turn. A value can be of any type, and another JSON function can make it a nested object or array:

<SqlLogicTest id="data_import_and_export/json/creating_json/json_object" />

To leave out the keys without a value, pass the result to `json_strip_nulls`.

Each key is text. Cast a key of another type, which PostgreSQL's `json_build_object` converts by itself:

<SqlLogicTest id="data_import_and_export/json/creating_json/object_keys" />

A key without a value fails with `json_object() requires an even number of arguments`, and a `NULL` key fails with `JSON key cannot be NULL`. When a key appears twice, the object holds both.

Two arrays of text, one with the keys and one with the values, also make an object. Both need a cast, as in `json_object('{id,name}'::TEXT[], '{7,Ana}'::TEXT[])`.

## Build a JSON array with json_array {#json-array}

`json_array` makes one array from values of different types:

<SqlLogicTest id="data_import_and_export/json/creating_json/json_array" />

## Combine rows into one JSON document {#json-agg}

`json_agg` collects a value from each row of a group. This query returns one document per customer, with the customer's orders in an array:

<SqlLogicTest id="data_import_and_export/json/creating_json/json_agg" />

`json_object_agg` makes an object with one key per row:

<SqlLogicTest id="data_import_and_export/json/creating_json/json_object_agg" />

Both return `NULL` for a query without rows. [JSON aggregate functions](json_functions.md#json-aggregate-functions) lists their variants, which skip `NULL` values or refuse repeated keys.

## Merge JSON documents with json_merge_patch {#merge-json}

`json_merge_patch` applies the second document to the first, as [JSON Merge Patch](https://datatracker.ietf.org/doc/html/rfc7396) defines it. A key of the second document is added or replaces the same key of the first, and `null` removes the key:

<SqlLogicTest id="data_import_and_export/json/creating_json/merge_patch" />

Nested objects merge the same way. With more than two documents, the function applies them one after the other.

## See also

- [JSON and JSONB data types](../../reference/sql/types/json.md): which values are valid, and how they compare and cast.
- [JSON Functions](json_functions.md): read fields and turn JSON into rows.
- [JSON files](../../data/formats/json.md): read, load and write JSON files.
