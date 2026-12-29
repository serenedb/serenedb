# execution

Running a plan. `plan` makes physical operators of the logical ones, and `pipeline` runs them in parallel. The files outside the directories are what every operator is made of: `operator`, its states, type and progress, and the context it runs in. `staged_source` hands out the work of the sources that take their rows through several stages: windows, ASOF joins and IE joins.

The operators are grouped by what they do. An operator's file has its name and its class is `Physical<Name>`: `join/hash_join` has `PhysicalHashJoin`. What only the operators of a group need is beside them.

| Directory | The operators |
|---|---|
| `aggregate` | GROUP BY and aggregates without groups |
| `command` | statements that change the catalog or the session: CREATE, ALTER, SET, ATTACH |
| `copy` | COPY TO, COPY FROM DATABASE and EXPORT |
| `cte` | WITH and WITH RECURSIVE |
| `dml` | INSERT, UPDATE, DELETE, TRUNCATE and MERGE on our tables |
| `explain` | EXPLAIN ANALYZE, and how a plan is shown |
| `explain/tree_renderer` | a plan as text, JSON, YAML, HTML or a graph |
| `filter` | WHERE and LIMIT |
| `index` | CREATE INDEX and REINDEX, and writing rows into an index |
| `join` | joins |
| `order` | ORDER BY, with and without LIMIT |
| `projection` | expressions, UNNEST, PIVOT, functions from table to table |
| `result` | where a query's result goes |
| `sample` | TABLESAMPLE |
| `scan` | reading a table or a table function |
| `set` | UNION |
| `window` | window functions; the functions themselves are in `server/function/window` |

What they are built from:

| Directory | What is in it |
|---|---|
| `collection` | rows of an operator kept in memory or in temporary files, by column or by row |
| `expression` | evaluates a bound expression over a batch of rows, one file per kind |
| `index_scan` | reading and searching our tables and their indexes |
| `index_scan/source` | where the columns of a match come from: the index itself, or the file its view reads |
| `pipeline` | cutting a plan into pipelines and running them as tasks |
| `plan` | from a logical operator to a physical one, one file per logical operator |
| `sort` | sorting more rows than fit into memory; the kernels are in `iresearch/utils/sort` |
