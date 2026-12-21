---
redirect_from:
    - /docs/clients/r
title: "Connect to SereneDB from R (RPostgres)"
sidebar_label: R
description: "Connect to SereneDB from R with RPostgres and DBI: the connection settings, a first query and its data.frame, the tested version, bulk loads with dbAppendTable, and the known limits."
sidebar_position: 10
split: page
---

# Connect to SereneDB from R (RPostgres)

SereneDB works with [RPostgres](https://rpostgres.r-dbi.org/), an R interface to PostgreSQL using the DBI specification. RPostgres is built on libpq and speaks the PostgreSQL protocol, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The example on this page runs with RPostgres 1.5.0 and DBI 1.4.0 against SereneDB 26.12.1. Support is partial: `dbWriteTable` fails, so tables are loaded with `dbCreateTable` and `dbAppendTable`, as [Bulk loading](#bulk-loading) shows.

## Install

```r
install.packages("RPostgres")
```

## Connect

```r
library(DBI)

con <- dbConnect(RPostgres::Postgres(),
    host = "localhost",
    port = 7890,
    dbname = "postgres",
    user = "postgres"
)
```

A server you reach from another machine needs a password: add `password = ...`, or read it from the `PGPASSWORD` environment variable, which libpq reads when the call names no password. [Connect](../../get-started/connect.md#connection-strings) lists the other settings.

## Create a table and insert data

```r
dbExecute(con, "
    CREATE TABLE IF NOT EXISTS articles (
        id INTEGER PRIMARY KEY,
        title TEXT,
        views INTEGER
    )
")

dbExecute(con, "INSERT INTO articles VALUES ($1, $2, $3)",
    params = list(1L, "Introduction to Vector Search", 4200L))
```

`dbExecute` returns the number of rows the statement changed: `0` for the `CREATE TABLE` and `1` for the `INSERT`.

## Query

Queries return a `data.frame`:

```r
df <- dbGetQuery(con, "SELECT title, views FROM articles ORDER BY views DESC")
print(df)
```

Output:

```text
                          title views
1 Introduction to Vector Search  4200
```

## Bulk loading

For large datasets, create the table with `dbCreateTable` and load the rows with `dbAppendTable`, which sends them with `COPY`:

```r
movies <- read.csv("movies.csv")
dbCreateTable(con, "movies", movies)
dbAppendTable(con, "movies", movies)
```

`dbCreateTable` takes the column names and types from the data frame, and `dbAppendTable` returns the number of rows it loaded.

## Cleanup

```r
dbDisconnect(con)
```

## Differences from PostgreSQL

- `dbWriteTable` fails with `syntax error at or near "dbWriteTable"`, with `copy = TRUE` or `FALSE`, with `append = TRUE` and with `overwrite = TRUE`: it wraps its work in `SAVEPOINT "dbWriteTable"`, and SereneDB has no `SAVEPOINT`. Use `dbCreateTable` and `dbAppendTable` instead. To replace a table, `DROP TABLE` it with `dbExecute` first.
- `dbBegin(con, name = ...)` inside a transaction fails, because it sets a savepoint. `dbBegin` and `dbCommit` without a name, and `dbWithTransaction`, work.
- `LISTEN` and `NOTIFY` are not supported.
