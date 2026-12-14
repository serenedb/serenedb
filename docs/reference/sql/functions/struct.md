---
redirect_from:
    - /docs/sql/functions/struct
title: "Struct Functions: build, read and update STRUCT values"
sidebar_label: Struct Functions
description: "Create STRUCT values with struct_pack or row, read fields by name or position with dot and bracket notation, and add or change fields with struct_update."
split: headings
sidebar_position: 9
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->

| Name                                                                         | Description                                                                                                              |
| :--------------------------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------- |
| [`struct.entry`](#structentry)                                               | Dot notation that serves as an alias for `struct_extract` from named `STRUCT`s.                                          |
| [`struct[entry]`](#structentry-bracket)                                      | Bracket notation that serves as an alias for `struct_extract` from named `STRUCT`s.                                      |
| [`struct[idx]`](#structidx)                                                  | Bracket notation that serves as an alias for `struct_extract` from unnamed `STRUCT`s (tuples), using an index (1-based). |
| [`remap_struct(input, target_type, mapping, defaults)`](#remap_structinput-target_type-mapping-defaults) | Return the `STRUCT` `input` as another `STRUCT` type.                                        |
| [`row(any, ...)`](#rowany-)                                                  | Create an unnamed `STRUCT` (tuple) containing the argument values.                                                       |
| [`struct_concat(structs...)`](#struct_concatstructs)                         | Merge the multiple `structs` into a single `STRUCT`.                                                                     |
| [`struct_contains(struct, entry)`](#struct_containsstruct-entry)             | Whether an unnamed `STRUCT` (tuple) contains the value `entry`.                                                          |
| [`struct_extract(struct, 'entry')`](#struct_extractstruct-entry)             | Extract the named entry from the `STRUCT`.                                                                               |
| [`struct_extract(struct, idx)`](#struct_extractstruct-idx)                   | Extract the entry from an unnamed `STRUCT` (tuple) using an index (1-based).                                             |
| [`struct_extract_at(struct, idx)`](#struct_extract_atstruct-idx)             | Extract the entry from a `STRUCT` (tuple) using an index (1-based).                                                      |
| [`struct_insert(struct, name := any, ...)`](#struct_insertstruct-name--any-) | Add field(s) to an existing `STRUCT`.                                                                                    |
| [`struct_keys(struct)`](#struct_keysstruct)                                  | Return the field names of a `STRUCT` as a list.                                                                          |
| [`struct_pack(name := any, ...)`](#struct_packname--any-)                    | Create a `STRUCT` containing the argument values. The entry name will be the bound variable name.                        |
| [`struct_position(struct, entry)`](#struct_positionstruct-entry)             | Return the position of the value `entry` in an unnamed `STRUCT` (tuple), starting at 1, or `NULL` if not found.          |
| [`struct_update(struct, name := any, ...)`](#struct_updatestruct-name--any-) | Add or update field(s) of an existing `STRUCT`.                                                                          |
| [`struct_values(struct)`](#struct_valuesstruct)                              | Return the values of a `STRUCT` as an unnamed `STRUCT` (tuple).                                                          |

#### `struct.entry` {#structentry}

Dot notation that serves as an alias for `struct_extract` from named `STRUCT`s.

<SqlLogicTest id="reference/sql/functions/struct/structentry" />

#### `struct[entry]` {#structentry-bracket}

Bracket notation that serves as an alias for `struct_extract` from named `STRUCT`s.

<SqlLogicTest id="reference/sql/functions/struct/structentry_bracket" />

#### `struct[idx]`

Bracket notation that serves as an alias for `struct_extract` from unnamed `STRUCT`s (tuples), using an index (1-based).

<SqlLogicTest id="reference/sql/functions/struct/structidx" />

#### `remap_struct(input, target_type, mapping, defaults)`

Return the `STRUCT` `input` as another `STRUCT` type. `target_type` is a `NULL` of that type, `mapping` names the field of `input` for each target field, and `defaults` holds the values of the other target fields:

<SqlLogicTest id="reference/sql/functions/struct/remap_struct" />

A target field that is in neither `mapping` nor `defaults` fails with `Missing target value "..." for remap`.

#### `row(any, ...)`

Create an unnamed `STRUCT` (tuple) containing the argument values. The result is a [`TUPLE`](../types/struct-and-row.md#tuples), whose fields are read by position.

<SqlLogicTest id="reference/sql/functions/struct/rowany" />

#### `struct_concat(structs...)`

Merge the multiple `structs` into a single `STRUCT`.

<SqlLogicTest id="reference/sql/functions/struct/struct_concat" />

#### `struct_contains(struct, entry)`

Whether an unnamed `STRUCT` (tuple) contains the value `entry`. A named `STRUCT` fails with `"struct_contains" can only be used on unnamed structs`. Alias: `struct_has`.

<SqlLogicTest id="reference/sql/functions/struct/struct_contains" />

#### `struct_extract(struct, 'entry')`

Extract the named entry from the `STRUCT`.

<SqlLogicTest id="reference/sql/functions/struct/struct_extract_entry" />

#### `struct_extract(struct, idx)`

Extract the entry from an unnamed `STRUCT` (tuple) using an index (1-based).

<SqlLogicTest id="reference/sql/functions/struct/struct_extract_idx" />

#### `struct_extract_at(struct, idx)`

Extract the entry from a `STRUCT` (tuple) using an index (1-based).

<SqlLogicTest id="reference/sql/functions/struct/struct_extract_at" />

#### `struct_insert(struct, name := any, ...)`

Add field(s) to an existing `STRUCT`.

<SqlLogicTest id="reference/sql/functions/struct/struct_insert" />

#### `struct_keys(struct)`

Return the field names of a `STRUCT` as a list. An unnamed `STRUCT` (tuple) has no field names and fails.

<SqlLogicTest id="reference/sql/functions/struct/struct_keys" />

#### `struct_pack(name := any, ...)`

Create a `STRUCT` containing the argument values. The entry name will be the bound variable name.

<SqlLogicTest id="reference/sql/functions/struct/struct_pack" />

#### `struct_position(struct, entry)`

Return the position of the value `entry` in an unnamed `STRUCT` (tuple), starting at 1, or `NULL` if not found. Alias: `struct_indexof`.

<SqlLogicTest id="reference/sql/functions/struct/struct_position" />

#### `struct_update(struct, name := any, ...)`

Add or update field(s) of an existing `STRUCT`.

<SqlLogicTest id="reference/sql/functions/struct/struct_update" />

#### `struct_values(struct)`

Return the values of a `STRUCT` as an unnamed `STRUCT` (tuple).

<SqlLogicTest id="reference/sql/functions/struct/struct_values" />
