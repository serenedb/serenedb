# planner

From a statement to a logical plan: what each name stands for, which function is meant, which type everything has, and which operators give the result.

| Directory | What is in it |
|---|---|
| `binder` | binds what the parser produced; its directories are those of `server/parser` |
| `binder/expression` | expressions |
| `binder/query_node` | queries |
| `binder/statement` | statements |
| `binder/tableref` | tables in FROM |
| `constraints` | bound constraints |
| `expression` | bound expressions, one file per kind, class `Bound<Name>Expression` |
| `expression_binder` | what an expression may contain by where it stands: WHERE, GROUP BY, a DEFAULT |
| `filter` | the filters a scan applies to a column, and what they rule out by its statistics alone |
| `index` | binding our indexes and queries that name them |
| `operator` | the logical operators, class `Logical<Name>` |
| `parsed_data` | bound CREATE statements |
| `query_node` | bound queries |
| `sql_export` | a plan as SQL again |
| `subquery` | making joins of subqueries that refer to the outer query |
| `tableref` | bound tables in FROM |
