---
title: DESCRIBE
description: "Show the columns and types of a table, view or query with DESCRIBE."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `DESCRIBE` statement shows the schema of a table, view or query.

## Usage

<SqlLogicTest id="sql/statements/describe/example_001" />

To describe a query, prepend `DESCRIBE` to a query.

<SqlLogicTest id="sql/statements/describe/example_002" />

A name after [`SHOW`](show.md) is read as a setting, not as a table.

<a id="alias"></a>

## See Also

For more examples, see the [guide on `DESCRIBE`](../../cookbook/meta/describe.md).
