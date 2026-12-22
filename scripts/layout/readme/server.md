# server

The database: SQL, the catalog, transactions and the log, the formats of others, and the ways in, which are the network and the shell. The tables themselves are stored, read and searched by the library in `iresearch/`; its README has the two rules by which files are sorted and named, here as well.

A statement passes through `parser` (from text to a statement), `planner` (from names to a logical plan), `optimizer` (to a faster plan with the same result) and `execution` (the plan as operators, run in parallel).

| Directory | What is in it |
|---|---|
| `app` | the process: command line, start and stop, the documentation built into the binary |
| `catalog` | what the databases contain: the interface, SereneDB's own catalog, the system catalogs |
| `database` | the running instance: its databases, connections and configuration |
| `execution` | the operators of a plan, and the pipelines that run them |
| `formats` | the formats of others (Parquet, CSV, JSON, Arrow, ...) and COPY |
| `function` | the SQL functions |
| `network` | the servers for PostgreSQL's protocol and for HTTP |
| `optimizer` | rewriting plans |
| `parser` | the grammar, and the statements and expressions it produces |
| `planner` | binding names and types, and building the logical plan |
| `remote` | what is somewhere else: PostgreSQL, ClickHouse, Iceberg, files on S3, Azure and HTTP |
| `replication` | receiving the changes of a PostgreSQL publication |
| `session` | one client: its settings, transaction, prepared statements and results |
| `shell` | the interactive shell |
| `storage` | our tables: rows and keys, versions, the log and recovery, backups |
