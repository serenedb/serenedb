# types

The SQL types and single values of them: how a value is stored, written as text and parsed. `logical_type` is a type, `value` a value of any type, and the other files are one type each, or what all types need: limits, and which column is meant (`column_index`). Many values at once are in `vector`.

How PostgreSQL names and numbers the types is in `server/catalog/types`, the SQL functions on them are in `server/function`.

| Directory | What is in it |
|---|---|
| `cast` | casts, one file per source type, and which of them happen without being asked for |
| `cast/variant` | casts from and to VARIANT |
| `name` | names in SQL: comparing them, finding one among many, and when one needs quotes |
| `name/keywords` | PostgreSQL's keywords |
| `operator` | arithmetic, comparison and conversion of single values |
| `statistics` | what is known about the values of a column: smallest, largest, how many are distinct |
| `text` | values of the scalar types as text, and numbers, dates and timestamps back |
| `variant` | VARIANT, a value that carries its type, and storing its parts as columns |
