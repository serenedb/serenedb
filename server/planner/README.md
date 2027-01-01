# planner

From a statement to a logical plan: what each name stands for, which function is meant, which type everything has, and which operators give the result.

Outside of the directories are the `binder` and what it knows while it binds (`bind_context`, `table_binding`, `column_qualifier`), definitions that the catalog keeps (`stored_definition`, `definition_recorder`, `routine`), and the check of a finished plan (`plan_verifier`).

| Directory | What is in it |
|---|---|
| `binder` | binds what the parser produced; its directories are those of `server/parser` |
| `binder/expression` | expressions |
| `binder/query_node` | queries |
| `binder/statement` | statements |
| `binder/tableref` | tables in FROM |
| `expression` | bound expressions, one file per kind, class `Bound<Name>Expression` |
| `expression_binder` | what an expression may contain by where it stands: WHERE, GROUP BY, a DEFAULT |
| `filter` | the filters a scan applies to a column, and turning them into those of `iresearch/formats/column/filter` where the library has one |
| `index` | binding our indexes and queries that name them |
| `operator` | the logical operators, class `Logical<Name>` |
| `query_node` | bound queries |
| `relation` | what a plan may ask of a table, a view or an index: its columns, keys and scans |
| `sql_export` | a plan as SQL again |
| `subquery` | making joins of subqueries that refer to the outer query |
| `tableref` | bound tables in FROM |
