---
redirect_from:
    - /docs/sql/functions
    - /docs/sql/functions/overview
    - /docs/sql/functions/nested
title: "SQL functions: call, chain and list them"
sidebar_label: Functions
description: Call SQL functions in SereneDB, chain them with the dot operator, list the built-in ones, and find the functions for each nested type.
sidebar_position: 6
split: headings
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './index.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

## Function Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />

## Function Chaining via the Dot Operator

A scalar function call can be written with its first argument in front, followed by a dot. The call `fn(arg1, arg2, arg3, ...)` and the call `arg1.fn(arg2, arg3, ...)` mean the same thing. Here is a plain call of the [`replace` function](text.md#replacestring-source-target):

<SqlLogicTest id="reference/sql/functions/index/example_001" />

The same query with the dot syntax:

<SqlLogicTest id="reference/sql/functions/index/example_002" />

### Using with Literals and Arrays

The dot syntax also applies to literals and to an element taken from an array. Parentheses around the first argument are optional, and they make the call easier to read:

<SqlLogicTest id="reference/sql/functions/index/example_003" />

<SqlLogicTest id="reference/sql/functions/index/example_004" />

<SqlLogicTest id="reference/sql/functions/index/example_005" />

`coalesce` and `ifnull` accept the dot syntax as well:

<SqlLogicTest id="reference/sql/functions/index/example_007" />

### Limitations

Only _scalar_ functions accept the dot syntax. A _table_ function written this way fails with a syntax error:

<SqlLogicTest id="reference/sql/functions/index/example_006" />

## Query Functions

The `sdb_functions()` table function lists every function built into the server.

<SqlLogicTest id="reference/sql/functions/index/example_008" />

Besides the columns above, `sdb_functions()` has a `parameters` column with the parameter names and a `description` column with a short description of the function, where one exists.

## Graph Functions

[Graph functions](./graph/index.md) run algorithms over a [property graph](../statements/create-property-graph.md): they rank its vertices, find communities and shortest paths, and measure the graph as a whole.

## Nested Functions

SereneDB has seven [nested data types](../types/index.md#nested--composite-types). The table links each one to its type page and to the page with its functions:

| Name     | Type page                                       | Functions page                                      |
| -------- | ----------------------------------------------- | --------------------------------------------------- |
| `ARRAY`  | [`ARRAY` type](../types/arrays-and-lists.md)   | [`ARRAY` functions](./lists-and-arrays.md)   |
| `LIST`   | [`LIST` type](../types/arrays-and-lists.md)     | [`LIST` functions](./lists-and-arrays.md)     |
| `MAP`    | [`MAP` type](../types/map.md)       | [`MAP` functions](map.md)       |
| `STRUCT` | [`STRUCT` type](../types/struct-and-row.md) | [`STRUCT` functions](struct.md) |
| `TUPLE`  | [`TUPLE` type](../types/struct-and-row.md)   | [`STRUCT` functions](struct.md) |
| `UNION`  | [`UNION` type](../types/union.md)   | [`UNION` functions](union.md)   |
| `VARIANT` | [`VARIANT` type](../types/variant.md) | [`VARIANT` examples](../types/variant.md#examples) |
