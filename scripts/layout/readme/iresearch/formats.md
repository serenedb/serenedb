# formats

The files of a segment: their layout, writing and reading. When a segment is written or merged is decided in `index`, and how its postings answer a query in `search`. The formats of others (Parquet, CSV, JSON) are in `server/formats`.

The files outside the directories are what the parts agree on: who receives the fields of a segment (`field_sink`), what a flush knows (`flush_state`), how terms are read (`term_reader`), where postings are (`posting_meta`).

| Directory | What is in it |
|---|---|
| `column` | the column store, and the norms (the lengths of fields, for scores) |
| `column/codecs` | how the values of a column are compressed, and the choice between the ways |
| `column/codecs/bytes` | any bytes: LZ4, Zstandard |
| `column/codecs/numeric` | numbers: bit packing, runs, ALP for floating point |
| `column/codecs/text` | strings: dictionaries, FSST, OnPair |
| `column/codecs/validity` | which rows are NULL |
| `column/internal` | what only the column store may include |
| `hnsw` | the HNSW graph for vector search |
| `index` | the fields and their terms |
| `index/term_dict` | the term dictionary: blocks of terms and the index over them |
| `ivf` | clusters of vectors for vector search |
| `ivf/quantizers` | how the vectors of a cluster are compressed |
| `posting` | the documents of a term and the positions in them, in blocks |
