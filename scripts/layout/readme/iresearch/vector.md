# vector

Batches of values in memory, the form in which data moves through a query. A `vector` holds values of one type, a `data_chunk` one vector per column, all of the same length. There is one file per way to store the values (`flat`, `constant`, `dictionary`, `sequence`, ...), and `unified_format` reads them all alike.

| Directory | What is in it |
|---|---|
| `executor` | applies a function of single values to whole vectors, one file per number of arguments |
| `operations` | operations on vectors of any type: compare, copy, hash, cast, make keys that sort like the values |
