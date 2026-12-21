---
title: "Connect to SereneDB from Go (pgx, database/sql)"
sidebar_label: Go
description: "Connect to SereneDB from Go with pgx or with lib/pq through database/sql. Insert rows with parameters and read query results."
sidebar_position: 4
split: page
---

# Connect to SereneDB from Go (pgx, database/sql)

SereneDB works with [pgx](https://pkg.go.dev/github.com/jackc/pgx/v5), a PostgreSQL driver for Go, and with [lib/pq](https://pkg.go.dev/github.com/lib/pq) through Go's `database/sql` package.

## Install

```sh
go get github.com/jackc/pgx/v5
```

## Connect

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5"
)

func main() {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, "postgres://postgres@localhost:7890/postgres")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(ctx)
```

## Create a table and insert data

```go
	_, err = conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS articles (
			id INTEGER PRIMARY KEY,
			title TEXT,
			views INTEGER
		)
	`)
	if err != nil {
		log.Fatal(err)
	}

	_, err = conn.Exec(ctx,
		"INSERT INTO articles VALUES ($1, $2, $3)",
		1, "Introduction to Vector Search", 4200)
	if err != nil {
		log.Fatal(err)
	}
```

## Query

```go
	rows, err := conn.Query(ctx, "SELECT title, views FROM articles ORDER BY views DESC")
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var title string
		var views int
		if err := rows.Scan(&title, &views); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s — %d views\n", title, views)
	}
	if err := rows.Err(); err != nil {
		log.Fatal(err)
	}
}
```

## Using lib/pq

```sh
go get github.com/lib/pq
```

This program adds a row to the `articles` table and reads the table back:

```go
package main

import (
	"database/sql"
	"fmt"
	"log"

	_ "github.com/lib/pq"
)

func main() {
	db, err := sql.Open("postgres", "host=localhost port=7890 dbname=postgres user=postgres sslmode=disable")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(
		"INSERT INTO articles VALUES ($1, $2, $3)",
		2, "Hybrid Search in Practice", 3100)
	if err != nil {
		log.Fatal(err)
	}

	rows, err := db.Query("SELECT title, views FROM articles ORDER BY views DESC")
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var title string
		var views int
		if err := rows.Scan(&title, &views); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s — %d views\n", title, views)
	}
	if err := rows.Err(); err != nil {
		log.Fatal(err)
	}
}
```

lib/pq requires TLS unless the connection string sets `sslmode`. With `sslmode=disable` it connects without TLS.

## Differences from PostgreSQL

- `tx.Begin` inside a pgx transaction fails, because the nested transaction needs a savepoint and SereneDB has no `SAVEPOINT`. The error aborts the outer transaction too.
