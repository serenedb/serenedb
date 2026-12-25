---
redirect_from:
    - /docs/sql/statements/set_variable
title: SET / RESET VARIABLE
description: "Store a value in a session variable with SET VARIABLE, read it in queries with getvariable(), and remove it with RESET VARIABLE."
split: headings
sidebar_position: 38
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './set-variable.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB supports the definition of SQL-level variables using the `SET VARIABLE` and `RESET VARIABLE` statements.

## Variable Scopes

SereneDB supports two levels of variable scopes:

| Scope     | Description                                                                                                                                                                                                                                                                                              |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SESSION` | Variables with a `SESSION` scope are local to you and only affect the current session.                                                                                                                                                                                                                   |
| `GLOBAL`  | Variables with a `GLOBAL` scope are specific [configuration option variables](../../settings.md#configuration-reference) that affect the entire SereneDB instance and all sessions. For example, see [Set a Global Variable](./set.md#set-a-global-variable). |

## `SET VARIABLE`

The `SET VARIABLE` statement assigns a value to a variable, which can be accessed using the `getvariable` call:

<SqlLogicTest id="reference/sql/statements/set-variable/example_001" />

If `SET VARIABLE` is invoked on an existing variable, it will overwrite its value:

<SqlLogicTest id="reference/sql/statements/set-variable/example_002" />

`$name := value` is a shorthand for `SET VARIABLE name = value`:

<SqlLogicTest id="reference/sql/statements/set-variable/example_008" />

Variables can have different types:

<SqlLogicTest id="reference/sql/statements/set-variable/example_003" />

Variables can also be assigned to results of queries:

<SqlLogicTest id="reference/sql/statements/set-variable/example_004" />

If a variable is not set, the `getvariable` function returns `NULL`:

<SqlLogicTest id="reference/sql/statements/set-variable/example_005" />

The `getvariable` function can also be used in a [`COLUMNS` expression](../expressions/star.md#columns-expression):

<SqlLogicTest id="sql/statements/set_variable/columns_expression/example_006" />

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

## `RESET VARIABLE`

The `RESET VARIABLE` statement unsets a variable.

<SqlLogicTest id="reference/sql/statements/set-variable/example_007" />

### Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />
