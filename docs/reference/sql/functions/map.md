---
redirect_from:
    - /docs/sql/functions/map
title: "Map Functions: look up, list and merge map entries"
sidebar_label: Map Functions
description: "Get the value for a key from a MAP column, or check whether a key or value is present. List keys and values, and merge maps with map_concat."
split: headings
sidebar_position: 10
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->

| Name                                                                      | Description                                                                                                                                                  |
| :------------------------------------------------------------------------ | :----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`cardinality(map)`](#cardinalitymap)                                     | The size of the map: the number of its entries.                                                                                                              |
| [`element_at(map, key)`](#element_atmap-key)                              | A list with the value stored under `key`, or an empty list when the map has no such key. A `key` of another type has to convert to the type of the map's keys. |
| [`map_concat(maps...)`](#map_concatmaps)                                  | One map with the entries of all the input `maps`. A key found in several maps gets its value from the last of them.                                         |
| [`map_contains(map, key)`](#map_containsmap-key)                          | Whether the map has the key.                                                                                                                                 |
| [`map_contains_entry(map, key, value)`](#map_contains_entrymap-key-value) | Whether the map has the key with that value.                                                                                                                 |
| [`map_contains_value(map, value)`](#map_contains_valuemap-value)          | Whether some key of the map has the value.                                                                                                                   |
| [`map_entries(map)`](#map_entriesmap)                                     | A list with one struct per entry, with the fields `key` and `value`.                                                                                         |
| [`map_extract(map, key)`](#map_extractmap-key)                            | A list with the value stored under `key`, or an empty list when the map has no such key. A `key` of another type has to convert to the type of the map's keys. |
| [`map_extract_value(map, key)`](#map_extract_valuemap-key)                | The value stored under `key`, or `NULL` when the map has no such key. A `key` of another type has to convert to the type of the map's keys.                  |
| [`map_from_entries(STRUCT(k, v)[])`](#map_from_entriesstructk-v)          | A map built from an array of entries.                                                                                                                        |
| [`map_keys(map)`](#map_keysmap)                                           | A list of the keys of the map.                                                                                                                               |
| [`map_values(map)`](#map_valuesmap)                                       | A list of the values of the map.                                                                                                                             |
| [`map(keys, values)`](#mapkeys-values)                                    | A map built from a list of `keys` and a list of `values` of the same length.                                                                                 |
| [`map()`](#map)                                                           | An empty map.                                                                                                                                                |
| [`map[entry]`](#mapentry)                                                 | The value stored under the key in brackets, or `NULL` when the map has no such key. A key of another type has to convert to the type of the map's keys.     |

#### `cardinality(map)`

Returns the size of the map: the number of its entries.

<SqlLogicTest id="reference/sql/functions/map/cardinality" />

#### `element_at(map, key)`

Returns a list with the value stored under `key`, or an empty list when the map has no such key. A `key` of another type works when it converts to the type of the map's keys, such as `'100'` or `100::BIGINT` for integer keys. A key that doesn't convert fails, such as `'a'` for integer keys or an integer for text keys. Alias: `map_extract(map, key)`.

<SqlLogicTest id="reference/sql/functions/map/element_at" />

#### `map_concat(maps...)`

Returns one map with the entries of all the input `maps`. When several maps have the same key, its value comes from the last map that has it.

<SqlLogicTest id="reference/sql/functions/map/map_concat" />

#### `map_contains(map, key)`

Returns whether the map has the key.

<SqlLogicTest id="reference/sql/functions/map/map_contains" />

#### `map_contains_entry(map, key, value)`

Returns whether the map has the key, with that value under it.

<SqlLogicTest id="reference/sql/functions/map/map_contains_entry" />

#### `map_contains_value(map, value)`

Returns whether some key of the map has the value.

<SqlLogicTest id="reference/sql/functions/map/map_contains_value" />

#### `map_entries(map)`

Returns the entries of the map as a list of structs, one per entry, each with the fields `key` and `value`.

<SqlLogicTest id="reference/sql/functions/map/map_entries" />

#### `map_extract(map, key)`

Returns a list with the value stored under `key`, or an empty list when the map has no such key. A `key` of another type works when it converts to the type of the map's keys, such as `'100'` or `100::BIGINT` for integer keys. A key that doesn't convert fails, such as `'a'` for integer keys or an integer for text keys. Alias: `element_at(map, key)`.

<SqlLogicTest id="reference/sql/functions/map/map_extract" />

#### `map_extract_value(map, key)`

Returns the value stored under `key`, or `NULL` when the map has no such key. A `key` of another type works when it converts to the type of the map's keys, such as `'100'` or `100::BIGINT` for integer keys. A key that doesn't convert fails, such as `'a'` for integer keys or an integer for text keys. Alias: `map[key]`.

<SqlLogicTest id="reference/sql/functions/map/map_extract_value" />

#### `map_from_entries(STRUCT(k, v)[])`

Returns a map built from an array of entries. Each entry is a struct of two fields, the key first and the value second, whatever the fields are named. The keys must be unique, and no key can be `NULL`.

<SqlLogicTest id="reference/sql/functions/map/map_from_entries" />

#### `map_keys(map)`

Returns a list of the keys of the map.

<SqlLogicTest id="reference/sql/functions/map/map_keys" />

#### `map_values(map)`

Returns a list of the values of the map.

<SqlLogicTest id="reference/sql/functions/map/map_values" />

#### `map(keys, values)`

Returns a map built from a list of `keys` and a list of `values` of the same length, pairing them in order: `map([100, 5], [42, 43])` is the same map as `MAP {100: 42, 5: 43}`. Each key must be unique, and no key can be `NULL`.

#### `map()`

Returns an empty map.

<SqlLogicTest id="reference/sql/functions/map/map" />

#### `map[entry]`

Returns the value stored under the key in brackets, or `NULL` when the map has no such key. A key of another type works when it converts to the type of the map's keys, such as `'100'` or `100::BIGINT` for integer keys. A key that doesn't convert fails, such as `'a'` for integer keys or an integer for text keys. Alias: `map_extract_value(map, key)`.

<SqlLogicTest id="reference/sql/functions/map/map_entry" />
