---
redirect_from:
- /docs/guides/meta/explain
- /docs/preview/guides/meta/explain
- /docs/stable/guides/meta/explain
title: "EXPLAIN: show query plans as text, JSON or Mermaid"
sidebar_label: 'EXPLAIN: Inspect Query Plans'
description: "Show the query plan of a SQL statement with EXPLAIN and choose which plans it prints with explain_output. Render the plan as JSON, YAML or Mermaid."
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<SqlLogicTest id="cookbook/meta/explain/example_001" />

The `EXPLAIN` statement displays the physical plan, i.e., the query plan that will get executed,
and is enabled by prepending the query with `EXPLAIN`.
The physical plan is a tree of operators that are executed in a specific order to produce the result of the query.
To generate an efficient physical plan, the query optimizer transforms the existing physical plan into a better physical plan.

To demonstrate, see the below example:

<SqlLogicTest id="cookbook/meta/explain/example_002" />

Note that the query is not actually executed – therefore, we can only see the estimated cardinality (shown as the `~N rows` line) for each operator, which is calculated by using the statistics of the base tables and applying heuristics for each operator.

Table scan operators display the fully qualified table name including catalog and schema (e.g., `memory.myschema.mytable`).

## Additional Explain Settings

The `EXPLAIN` statement supports additional settings that can be used to control the output. These settings are controlled via the `explain_output` pragma. The following values are available:

`physical_only` is the default setting. It shows only the physical plan.

<SqlLogicTest id="cookbook/meta/explain/example_003" />

`optimized_only` shows only the optimized plan.

<SqlLogicTest id="cookbook/meta/explain/example_004" />

`all` shows the unoptimized logical plan, the optimized logical plan and the physical plan, each after a line with its name (`logical_plan`, `logical_opt`, `physical_plan`).

<SqlLogicTest id="cookbook/meta/explain/example_005" />

## Output Formats

`EXPLAIN (FORMAT name)` picks how the plan is rendered: `text` (the default tree of boxes), `compact` (one operator per line, with its filter trees indented below it and a value that holds a `;`, a brace or a double quote written in double quotes, for programs and AI agents that read plans), `json`, `yaml`, `html`, `graphviz` or `mermaid`.

<SqlLogicTest id="cookbook/meta/explain/example_006" />

Over the PostgreSQL protocol `EXPLAIN` returns a single `QUERY PLAN` column, as PostgreSQL does. A `text` or `compact` plan comes back one row per line; the other formats come back one row per plan that holds the whole document, so a client can parse a `json` plan as it is.

## See Also

For more information, see the ["Profiling" page](../performance/profiling.md).
