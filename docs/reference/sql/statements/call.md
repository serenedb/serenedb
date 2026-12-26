---
redirect_from:
    - /docs/sql/statements/call
title: "CALL: run a table function or procedure"
sidebar_label: CALL
description: "Use CALL to run a table function such as sdb_functions() and return its rows, or to run a procedure created with CREATE PROCEDURE."
split: headings
sidebar_position: 6
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './call.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The `CALL` statement invokes the given [table function](../select/joins.md#table-functions) and returns the results.

`CALL` also runs a procedure created with `CREATE PROCEDURE`, and only `CALL` does: a query that calls a procedure fails with `name() is a procedure`. A function created with `CREATE FUNCTION` is called from a query; `CALL` refuses it with `name() is not a procedure`. When a procedure and a function share a name, the arguments pick the overload and its kind decides.

An `OUT` parameter of a procedure takes an argument too, usually `NULL`, which is not evaluated. The arguments for all `OUT` parameters can also be left out together:

<SqlLogicTest id="reference/sql/statements/call/out_parameter" />

## Examples

Invoke the 'sdb_functions' table function:

<SqlLogicTest id="reference/sql/statements/call/example_001" />


Invoke the 'range' table function:

<SqlLogicTest id="reference/sql/statements/call/example_002" />


Select only the functions where the name starts with `ST_`:

<SqlLogicTest id="reference/sql/statements/call/example_003" />


## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />
