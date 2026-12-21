---
redirect_from:
    - /docs/clients/psql
title: "Connect to SereneDB with psql"
sidebar_label: psql
description: "Connect to SereneDB with psql, the PostgreSQL terminal client. Run SQL, describe tables and load CSV files with COPY."
sidebar_position: 1
split: page
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Connect to SereneDB with psql

[psql](https://www.postgresql.org/docs/current/app-psql.html) is PostgreSQL's interactive terminal client. It works directly with SereneDB.

## Connect

```sh
psql -h localhost -p 7890 -U postgres
```

[Connect](../../get-started/connect.md) shows connection strings, the environment variables psql reads and TLS.

## Useful commands

| Command | Description |
|---|---|
| `\l` | List databases |
| `\d` | List tables |
| `\d table_name` | Describe a table |
| `\d+` | List tables with sizes |
| `\i file.sql` | Execute a SQL file |
| `\timing` | Toggle query timing |
| `\q` | Quit |

## Running queries

Run any SQL statement at the prompt and terminate it with a semicolon:

<SqlLogicTest id="integrations/sql-clients/psql/example_001" />

## Importing CSV

Use the server-side `COPY ... FROM` statement to load a CSV file into an existing table:

<SqlLogicTest id="integrations/sql-clients/psql/example_002" />

## Tips

- Use **Tab** to auto-complete table and column names
- Press **Ctrl+R** to search command history
- Use `\timing` to benchmark queries
