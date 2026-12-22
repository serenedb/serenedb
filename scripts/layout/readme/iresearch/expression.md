# expression

Expressions after binding: every name is a column, and every function its implementation. The filters a scan applies to the columns of a segment are made of them, and so are the plans in `server/planner`.

There is one file per kind of expression, with the class `Bound<Name>Expression`. `expression` is their base, `iterator` visits a tree of them, and `column_index`, `projection_index`, `storage_index` and `table_index` say which column is meant.

| Directory | What is in it |
|---|---|
| `executor` | evaluates an expression over a batch of rows, one file per kind |
| `filter` | the filters a scan applies to a column, and what they rule out by its statistics alone |
| `function` | what a function looks like to the expression that calls it; the functions are in `server/function` |
