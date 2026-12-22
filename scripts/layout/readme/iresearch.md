## Directories

This directory is SereneDB's own format as a library: what it takes to write, read, merge and search its segments without a database around them, the way Parquet or Vortex are used. What only the database needs (SQL, the catalog, the log, other formats, the network) is in `server/`. `server/` builds on this directory, never the other way round: an include from here into `server/` is one that is left to remove.

| Directory | What is in it |
|---|---|
| `analysis` | tokenizers: from a value to the terms that are indexed and searched |
| `expression` | bound expressions, what evaluates them, and the filters on columns made of them |
| `formats` | the files of a segment: their layout, writing and reading |
| `index` | segments: writing them from rows, reading, deleting rows, merging |
| `io` | files, the cache of files and the buffer pool |
| `parallel` | tasks and the threads that run them |
| `search` | from a filter to its documents, their number or the best of them |
| `types` | SQL types and their values: text, casts, arithmetic, statistics |
| `utils` | general code that knows nothing about the rest |
| `vector` | batches of values in memory, and operations on them |

Two rules hold here and in `server/`:

- **Files are sorted by purpose, not by topic.** A wildcard search has its tokenizer in `analysis`, its filter in `search/filters`, its check of a document in `search/match` and its automaton in `utils/automaton`. A topic that has one purpose stays whole: everything about Unicode, collations and calendars is in `utils/icu`.
- **The path carries the context, the file name only the rest:** `formats/hnsw/graph.hpp`, not `formats/hnsw/hnsw_graph.hpp`. Class names stay complete, so that `HnswGraph` can be found without its path.
