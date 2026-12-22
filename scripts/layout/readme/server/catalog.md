# catalog

What a database contains: schemas, tables, indexes, functions, roles.

The files outside the directories are the interface every database implements, with looking objects up, dependencies between them and privileges. SereneDB implements it in `store`; PostgreSQL, ClickHouse and Iceberg do in `server/remote`.

| Directory | What is in it |
|---|---|
| `entry` | the objects, one file per kind |
| `store` | SereneDB's catalog: versions of its objects, snapshots for transactions, and how it is kept in the log |
| `secret` | the credentials for other databases and files |
| `tokenizer` | the options of text search dictionaries |
| `types` | how PostgreSQL names and numbers our types |

The system schemas have a file per function, table and view, named after it:

| Directory | What is in it |
|---|---|
| `information_schema` | the standard's schema |
| `pg_catalog` | PostgreSQL's schema |
| `sdb` | our own: what PostgreSQL has no name for |
| `functions`, `tables`, `views` | in each of them |
| `system` | what they are made of: scanning rows that are computed, the list of all of them, the objects every database starts with |

What is copied from PostgreSQL's own catalog is generated into `third_party/postgres-cmake/`.
