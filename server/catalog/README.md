# catalog

What the server contains: databases, schemas, tables, views, indexes, functions, roles, foreign servers. Everything that has a name is an object here, with an owner, rights and dependencies, and is found, changed and logged in the same way.

An `object` has a `kind`, an `oid` and a `definition`. All of them at one moment are a `version`, and a `view` is what one transaction sees of it. `transaction` changes them, and `lookup` finds one by its name.

| Directory | What is in it |
|---|---|
| `definition` | definitions as SQL: printing them, and the objects they name |
| `log` | objects and their changes as records of the log |
| `rights` | roles and what they may do |
| `secret` | the credentials for other databases and files |
| `statement` | the statements that change the catalog, one file per kind of object or action |
| `tokenizer` | text search dictionaries: their options, making tokenizers of them, and tokenizers that evaluate SQL |
| `types` | how PostgreSQL names and numbers our types |

The system schemas have a file per table and view, named after it, and a file per group of functions:

| Directory | What is in it |
|---|---|
| `information_schema` | the standard's schema |
| `pg_catalog` | PostgreSQL's schema |
| `sdb` | our own: what PostgreSQL has no name for |
| `functions`, `tables`, `views` | in each of them |
| `system` | what they are made of: scanning rows that are computed, the list of all of them, the objects every database starts with |

What is copied from PostgreSQL's own catalog is generated into `third_party/postgres-cmake/`.
