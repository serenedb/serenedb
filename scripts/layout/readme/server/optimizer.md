# optimizer

Rewrites a logical plan into a faster one with the same result. `optimizer` runs the passes in their order. The passes are here side by side, so that the directory reads as their list; a pass that has become large has a directory, and so has what several passes share.

| Directory | What is in it |
|---|---|
| `compressed_materialization` | smaller forms of values between operators that keep them |
| `join_order` | in which order to join |
| `matcher` | patterns of expressions and operators, for the rules |
| `pullup` | moving filters up, one file per operator |
| `pushdown` | moving filters down to the scans, one file per operator |
| `relation_statistics` | how many rows and distinct values a join gets |
| `rule` | rules that simplify one expression |
| `search` | using our indexes: filters, scores and vector search as index scans |
| `statistics` | what is known about the values of each column, passed up the plan |
| `statistics/expression` | through expressions |
| `statistics/operator` | through operators |
