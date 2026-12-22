# formats

The files of a segment: their layout, writing and reading. When a segment is written or merged is decided in `index`, and how its postings answer a query in `search`. The formats of others (Parquet, CSV, JSON) are in `server/formats`.

The files outside the directories are what the parts agree on: who receives the fields of a segment (`field_sink`), what a flush knows (`flush_state`), how terms are read (`term_reader`), where postings are (`posting_meta`), which rows a vector of a list column belongs to (`ann_entries`), and the file that holds the fields with all their parts (`index_writer`, `field_writer`, `index_meta`).

| Directory | What is in it |
|---|---|
| `column` | the column store |
| `column/codecs` | how the values of a column are compressed, and the choice between the ways |
| `column/codecs/bytes` | any bytes: LZ4, Zstandard |
| `column/codecs/numeric` | numbers: bit packing, runs, ALP for floating point |
| `column/codecs/text` | strings: dictionaries, FSST, OnPair |
| `column/codecs/validity` | which rows are NULL |
| `column/filter` | which rows a filter on a column keeps, asked of whole blocks and dictionaries where they can answer |
| `hnsw` | the HNSW graph for vector search |
| `ivf` | clusters of vectors for vector search |
| `ivf/cuda` | the parts of a cluster build that run on an NVIDIA GPU |
| `ivf/cuda/kernels` | the code compiled for the GPU itself |
| `ivf/quantizers` | how the vectors of a cluster are compressed |
| `norm` | the lengths of fields, for scores, in a file of their own |
| `posting` | the documents of a term and the positions in them, in blocks |
| `term_dict` | the term dictionary: blocks of terms and the index over them |
