---
title: "JSON Type: validation rules and casts to SQL types"
sidebar_label: JSON Type
description: "Store JSON in a JSON column in SereneDB: which values it accepts, why whitespace and key order matter, and how to cast JSON to STRUCT and other types."
sidebar_position: 5
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB supports `json` via the `JSON` logical type. For example:

<SqlLogicTest id="data_import_and_export/json/json_type/example_001" />

Logically, the `JSON` type is similar to a `VARCHAR`, but with the restriction that it must be valid JSON.
Physically, the data is stored as a `VARCHAR`.

For example, you can't parse invalid JSON:

<SqlLogicTest id="data_import_and_export/json/json_type/example_002" />

Instead, what you probably want here is `SELECT '"quoted"'::JSON`.

The error names the byte of the input where parsing stopped, counted from 0, and the reason:

<SqlLogicTest id="data_import_and_export/json/json_type/example_010" />

Besides standard JSON, the `JSON` type accepts `NaN`, `Infinity` and `-Infinity` as numbers and a trailing comma after the last element of an array or the last member of an object, as the [JSON readers](../../data_import_and_export/json/loading_json.md#parsing-rules) do by default:

<SqlLogicTest id="data_import_and_export/json/json_type/example_011" />

A value of any nesting depth is accepted. A byte order mark at the start of a value is an error: `byte order mark (BOM) is not supported`.

Since the data is stored physically as a `VARCHAR`, whitespace is significant:

<SqlLogicTest id="data_import_and_export/json/json_type/example_003" />

Please note that whitespaces are kept in roundtrips:

<SqlLogicTest id="data_import_and_export/json/json_type/example_004" />

The order of keys in objects is significant:

<SqlLogicTest id="data_import_and_export/json/json_type/example_005" />

Duplicate keys are allowed in JSON objects:

<SqlLogicTest id="data_import_and_export/json/json_type/example_006" />

`->`, `->>`, `#>`, `#>>`, `json_extract_path` and `json_extract_path_text` take the first of duplicate keys.

We allow any of SereneDB's types to be cast to JSON, and JSON to be cast back to any of SereneDB's types, for example, to cast `JSON` to SereneDB's `STRUCT` type, run:

<SqlLogicTest id="data_import_and_export/json/json_type/example_007" />

And back:

<SqlLogicTest id="data_import_and_export/json/json_type/example_008" />

This works for our nested types as shown in the example, but also for non-nested types:

<SqlLogicTest id="data_import_and_export/json/json_type/example_009" />

The only exception to this behavior is the cast from `VARCHAR` to `JSON`, which does not alter the data, but instead parses and validates the contents of the `VARCHAR` as JSON.
