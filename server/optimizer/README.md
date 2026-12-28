# optimizer

Rewrites a logical plan into a faster one with the same result. `optimizer` runs the passes in their order. The passes are here side by side, so that the directory reads as their list; a pass that has become large has a directory with its name. Several passes share `column_binding_replacer`, `expression_pattern`, `aggregate_rewrite` and `aggregate_rewrite_helper`.

| Directory | What is in it |
|---|---|
| `aggregate_reuse` | answering an aggregate from another one |
| `compressed_materialization` | smaller forms of values between operators that keep them |
| `cte_filter_pusher` | moving filters into a WITH query |
| `filter_pullup` | moving filters up, one file per operator |
| `filter_pushdown` | moving filters down to the scans, one file per operator |
| `join_filter_pushdown` | filters a join finds while it runs, for the scan of its other side |
| `join_order` | in which order to join |
| `relation_statistics` | how many rows and distinct values a join gets |
| `rule` | rules that simplify one expression |
| `search` | using our indexes: filters, scores and vector search as index scans |
| `statistics` | what is known about the values of each column, passed up the plan |
| `statistics/expression` | through expressions |
| `statistics/operator` | through operators |
