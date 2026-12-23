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

[psql](https://www.postgresql.org/docs/current/app-psql.html) is PostgreSQL's interactive terminal client. It works directly with SereneDB: give it SereneDB's port, `7890`, because psql connects to port `5432` unless told otherwise.

The commands on this page run with psql 18.7 against SereneDB 26.12.1. The `serenedb` binary includes a client that takes the same flags, [`serenedb psql`](../../reference/cli/serenedb-psql.md), for machines without psql.

## Connect

```sh
psql -h localhost -p 7890 -U postgres
```

psql also takes a connection string in place of the flags:

```sh
psql "postgresql://postgres@localhost:7890/postgres"
```

[Connect](../../get-started/connect.md) shows connection strings, the environment variables psql reads and TLS.

## First query

```sql
SELECT version();
```

Output:

```text
              version
------------------------------------
 PostgreSQL 18.6 (SereneDB 26.12.1)
(1 row)
```

The version string names the PostgreSQL version SereneDB reports to clients, and the SereneDB release in parentheses.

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

The server reads that file, so the path is on the server's machine. To load a file from the machine psql runs on, use psql's `\copy`, which takes the same options and sends the file over the connection:

```text
\copy movies FROM 'movies.csv' WITH (FORMAT CSV, HEADER TRUE)
```

## Tips

- Use **Tab** to auto-complete table and column names
- Press **Ctrl+R** to search command history
- Use `\timing` to benchmark queries
