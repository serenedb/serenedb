---
redirect_from:
    - /docs/data_import_and_export/json/json_type
title: "JSON and JSONB types: casts, comparison"
sidebar_label: JSON Type
description: "JSON vs JSONB: PostgreSQL's jsonb stores a parsed binary form; in SereneDB both are one type that validates values and keeps their text. Casts, comparison."
sidebar_position: 11
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

In PostgreSQL, `json` keeps the text of a document as written, and `jsonb` stores it in a parsed binary form that a `gin` index can search. In SereneDB, `JSON` and `JSONB` are one type that checks each value is valid JSON and keeps its text, and an [inverted index](../../../search/json.md) searches the fields of a JSON column.

A value of the type `JSON` is a valid JSON document, such as an object, an array or a number. `JSONB` is another name for the same type, and SereneDB keeps the text of each value exactly as it was written:

<SqlLogicTest id="reference/sql/types/json/create_table" />

`->>` reads a field as text, and `->` reads it as JSON. [JSON Functions](../functions/json.md) lists the other operators and functions, and [JSON files](../../../data/formats/json.md) shows how to read and write JSON files.

## JSON vs JSONB {#json-vs-jsonb}

A column declared as `JSONB` is a `json` column, and drivers see the type `json`. White space, key order and duplicate keys stay in the value:

<SqlLogicTest id="reference/sql/types/json/same_type" />

PostgreSQL has two types: `json`, which keeps the text, and `jsonb`, which stores the document in parsed form. These points differ for an application that uses them:

| | `JSON` and `JSONB` in SereneDB | `json` in PostgreSQL | `jsonb` in PostgreSQL |
|---|---|---|---|
| White space and key order | kept | kept | not kept |
| Duplicate keys | all kept; `->` and `->>` read the first | all kept; `->` and `->>` read the last | only the last is kept |
| Numbers | kept as written, such as `1e2` | kept as written | printed as `numeric`, such as `100` |
| `=`, `GROUP BY` and `DISTINCT` | [compare the text](#compare-json-values) | not supported | compare the documents |
| `NaN`, `Infinity` and trailing commas | [accepted](#valid-json) | rejected | rejected |
| Index on the fields | [inverted index](../../../search/json.md) | no `gin` index | `gin` index |

## Can JSONB be an array? {#jsonb-array}

Yes. A `JSONB` value, like a `JSON` one, can be any JSON value: an array, an object, a string, a number, `true`, `false` or `null`. `->` and `->>` take an array position counted from 0, and `json_array_length` counts the elements:

<SqlLogicTest id="reference/sql/types/json/jsonb_array" />

## Replace jsonb operators and functions {#jsonb-functions}

SereneDB has none of the `jsonb_*` functions, but many of them have a `json_*` form that takes the same arguments, such as `json_build_object`, `json_agg` and `json_array_elements`. `to_jsonb` exists and returns `json`.

The operators that PostgreSQL has only for `jsonb` become function calls:

| PostgreSQL | SereneDB |
|---|---|
| `doc @> '{"a": 1}'` | `json_contains(doc, '{"a": 1}')`. It also finds the value deeper in the document, and `1` doesn't match `1.0`. |
| `doc ? 'a'` | `json_exists(doc, 'a')`. It looks only for keys. |
| `doc \|\| '{"a": 1}'` | `json_merge_patch(doc, '{"a": 1}')`. It merges nested objects too, and a `null` removes the key. |
| `doc - 'a'` | `json_remove(doc, '$.a')` |
| `doc #- '{a,b}'` | `json_remove(doc, '$.a.b')` |
| `jsonb_set(doc, '{a}', '2')` | `json_set(doc, '$.a', '2')` |

<SqlLogicTest id="reference/sql/types/json/jsonb_functions" />

The operator `||` joins the texts of two JSON values, and the result is a `TEXT` value that isn't valid JSON.

To change a field in a table, store the result of one of these functions. An `UPDATE` can't assign to a subscript such as `payload['status']`:

<SqlLogicTest id="reference/sql/types/json/update_field" />

Functions that change a document remove its white space and can rewrite its numbers: here, `19.90` became `19.9`.

## Valid and invalid JSON {#valid-json}

SereneDB checks each value when you store it in a `JSON` column or cast text to `JSON`. The error for invalid JSON names the reason and the byte where parsing stopped, counted from 0:

<SqlLogicTest id="reference/sql/types/json/invalid" />

`json_valid` checks a text without raising an error, and `TRY_CAST` turns invalid text into `NULL`:

<SqlLogicTest id="reference/sql/types/json/check_text" />

A JSON string needs its own double quotes, so the JSON form of the text `Ana` is `"Ana"`. `to_json` adds the quotes, and `#>> '{}'` removes them:

<SqlLogicTest id="reference/sql/types/json/text_values" />

Besides standard JSON, the type accepts the numbers `NaN`, `Infinity` and `-Infinity`, and a comma after the last element of an array or object. The [JSON readers](../../../data/formats/json.md#parsing-rules) accept the same by default:

<SqlLogicTest id="reference/sql/types/json/extra_forms" />

Values can nest to any depth. An empty string is not valid JSON. A byte order mark at the start of a value fails with `byte order mark (BOM) is not supported`.

## Compare JSON values {#compare-json-values}

`=` compares the text of two `JSON` values, so white space, key order and the form of numbers all count. `json_normalize` returns a document with sorted keys and no white space, which makes two documents with the same content equal:

<SqlLogicTest id="reference/sql/types/json/compare" />

`json_normalize` keeps every significant digit. The decimals `1.20`, `1.2` and `12e-1` become the same number, while `0.10000000000000001` stays distinct from `0.1`. An integer and a decimal, such as `1` and `1.0`, also stay distinct.

`GROUP BY`, `DISTINCT` and `ORDER BY` use the text, so group by `json_normalize(doc)` to bring equal documents together.

## Duplicate keys in a JSON object {#duplicate-keys}

An object can hold the same key more than once. The operators that read a field, such as `->` and `#>>`, return its first value, and so do `json_extract_path` and `json_extract_path_text`. PostgreSQL returns the last one:

<SqlLogicTest id="reference/sql/types/json/duplicate_keys" />

A cast of such an object to a `STRUCT` fails with an error that names the key.

## JSON null and SQL NULL {#json-null}

The `null` in a document is a JSON value. `->` returns it as JSON, which is different from SQL `NULL`, and `->>` returns it as SQL `NULL`. A missing key gives SQL `NULL` with both:

<SqlLogicTest id="reference/sql/types/json/json_null" />

`json_exists(doc, 'email')` tells the last two rows apart: it is true when the key exists, whatever its value.

## Cast SQL values to JSON {#cast-to-json}

A cast to `JSON` gives a value its JSON form:

<SqlLogicTest id="reference/sql/types/json/cast_to_json" />

| SQL value | JSON value |
|---|---|
| Numbers, `BOOLEAN` | a number, `true` or `false` |
| Dates, times, `UUID`, `INET`, `MACADDR`, `BYTEA` | a string with the text of the value |
| `oid`, `regclass`, `xid`, `pg_lsn` and the other types of the system catalogs | a string with the text of the value |
| Lists and arrays | an array |
| `STRUCT`, `MAP` and composite types | an object |
| `ROW(...)` | an array, since its fields have no names |
| `TEXT` | the document that the text holds, or an error when the text isn't valid JSON |
| `NULL` | SQL `NULL` |

Other types cast too; the notes in [Data type compatibility](../../postgresql-compatibility/data-types.md) cover the ones whose JSON form differs from PostgreSQL's. [Creating JSON](../functions/json.md) shows the functions that build objects and arrays.

## Cast JSON to SQL types {#cast-from-json}

A `JSON` value casts to a type that fits it. A JSON `null` becomes SQL `NULL`:

<SqlLogicTest id="reference/sql/types/json/cast_from_json" />

A string converts by the rules for text, so `"42"` casts to the integer 42. A cast to `TEXT` returns the document itself, with the double quotes of a string.

An object casts to a `STRUCT` when both have the same keys. An extra key or a missing one fails the cast:

<SqlLogicTest id="reference/sql/types/json/cast_to_struct" />

`from_json` takes the fields you want with their types. It ignores the other keys, and a missing key becomes `NULL`:

<SqlLogicTest id="reference/sql/types/json/from_json" />

[Transforming JSON to nested types](../functions/json.md#transforming-json-to-nested-types) describes `from_json` and its strict form.

## See also

- [JSON Functions](../functions/json.md): read fields, loop over arrays and aggregate rows.
- [Indexing JSON](../../../search/json.md): search the fields of a JSON column.
- [`VARIANT` type](./variant.md): documents whose values keep their SQL types.
- [JSON files](../../../data/formats/json.md): read, load and write JSON files.
