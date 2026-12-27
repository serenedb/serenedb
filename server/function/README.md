# function

The SQL functions. A file is named after its function, or after what its functions have in common, and `functions.json` in each directory declares them with their arguments and descriptions. Functions of the system schemas are in `server/catalog`.

The files outside the directories are what a kind of function is (scalar, aggregate, table, window, macro), and choosing one by name and arguments. Casts are in `iresearch/types/cast`: the library needs them too.

| Directory | What is in it |
|---|---|
| `aggregate` | aggregates |
| `aggregate/algebraic` | made of a few sums: avg, stddev, corr |
| `aggregate/distributive` | those whose parts can be aggregated again: count, sum, min, bool_and |
| `aggregate/holistic` | those that need all values: median, mode, quantiles |
| `aggregate/nested` | those that return a nested value: list, histogram |
| `aggregate/regression` | regr_* |
| `aggregate/variant` | over VARIANT |
| `ai` | calls to language and embedding models |
| `builtin` | all functions, types and macros every database starts with: their list, and registering them |
| `graph` | algorithms over the vertices and edges of a graph: paths, ranks, communities |
| `pragma` | PRAGMA |
| `search` | the functions of full-text search: ts_*, tokenizers, minhash |
| `search/highlight` | highlighting a match in a text |
| `spatial` | geometry |
| `spatial/boost` | those that Boost.Geometry computes |
| `spatial/geometry` | a geometry in memory and as bytes |
| `spatial/util` | what the spatial functions share |
| `table` | functions that return a table: range, unnest, read_text, tpch |
| `types` | PostgreSQL's types: their input, output, casts and operators |
| `window` | window functions |
| `window/aggregator` | an aggregate over a frame |

`scalar` has a directory per type or subject:

| Directory | What is in it |
|---|---|
| `array`, `list`, `map`, `struct`, `union`, `variant` | nested values |
| `bit`, `blob`, `enum`, `json` | one type each |
| `date`, `timestamptz` | dates and times, without and with a time zone |
| `comparison`, `operator`, `math`, `random` | operators and numbers |
| `string` | strings |
| `string/regexp` | regular expressions |
| `markdown` | Markdown |
| `sequence` | nextval and currval |
| `system` | about the connection, its settings and its transaction |
| `generic` | for any type: least, nullif, hash, casts |
| `debug` | for tests |
| `compressed_materialization` | smaller forms of values, which the optimizer uses between operators |
| `tablefilter` | the filters a join or a top-N passes to a scan |
