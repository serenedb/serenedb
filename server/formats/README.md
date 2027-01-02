# formats

The formats of others, for reading files and for COPY. Our own format is in `iresearch/formats`.

A format only does what is different about it. Everything else exists once, for all of them. The files outside the directories are what several formats share: filters pushed into a reader (`pushed_filters`, `raw_predicates`), a reader that gives the rows of one file (`row_reader`) and a function that describes files (`file_metadata`), field ids, and reading bytes (`byte_cursor`, `arena_span`, `protobuf`).

| Directory | What is in it |
|---|---|
| `copy` | COPY FROM and TO: options, input from a client, output to files |
| `encoding` | the encodings of text: their names, reading and writing them |
| `multi_file` | many files read as one table: patterns, Hive partitions, columns that differ |
| `rows` | text formats: cutting a file into ranges and ranges into rows; writing rows, also those of Avro and of PostgreSQL's binary format |
| `values` | a field's text or bytes to a value and back, as PostgreSQL writes it |

The formats:

| Directory | What is in it |
|---|---|
| `arrow` | Arrow, from and to memory and files |
| `arrow/appender` | our vectors as Arrow arrays, by type |
| `arrow/ipc` | the messages of Arrow's stream and file |
| `arrow/scanner` | reading Arrow files and streams |
| `arrow/writer` | writing them |
| `avro` | Avro |
| `binary` | PostgreSQL's binary COPY |
| `csv` | CSV, and PostgreSQL's text format, which is the same with another dialect |
| `csv/reader` | reading a file in buffers |
| `csv/sniffer` | finding out a file's dialect, header and the types of its columns |
| `flatgeobuf` | FlatGeobuf: shapes and their properties, with a tree over their boxes |
| `json` | JSON, as an array or a value per line |
| `markdown` | Markdown, cut into its blocks |
| `osm` | OpenStreetMap's nodes, ways and relations |
| `otlp` | OpenTelemetry's logs, metrics and traces |
| `parquet` | Parquet |
| `parquet/decoder` | from an encoded page to values, by encoding |
| `parquet/encoding` | the bits of those encodings, to read and to write |
| `parquet/reader` | reading a column, by type |
| `parquet/thrift` | Thrift, which Parquet's metadata is written in |
| `parquet/writer` | writing a column, by type |
| `shapefile` | ESRI's shapefiles: shapes, their attributes and coordinate system |
