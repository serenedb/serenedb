# types

The SQL types and single values of them: how a value is stored, written as text and parsed. `logical_type` is a type, `value` a value of any type, and most other files are one type each. Many values at once are in `vector`.

How PostgreSQL names and numbers the types is in `server/catalog/types`. SQL's casts and functions on them are in `server/function`.

| Directory | What is in it |
|---|---|
| `operator` | arithmetic, comparison and conversion of single values |
| `statistics` | what is known about the values of a column: smallest, largest, how many are distinct |
| `variant` | VARIANT, a value that carries its type, and storing its parts as columns |
