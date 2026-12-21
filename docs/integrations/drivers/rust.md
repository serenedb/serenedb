---
redirect_from:
    - /docs/clients/rust
title: "Connect to SereneDB from Rust (tokio-postgres)"
sidebar_label: Rust
description: "Connect to SereneDB from Rust with tokio-postgres, an async PostgreSQL client: the connection string, a first query and its output, the tested version, and what differs from PostgreSQL."
sidebar_position: 7
split: page
---

# Connect to SereneDB from Rust (tokio-postgres)

SereneDB works with [tokio-postgres](https://docs.rs/tokio-postgres/), an async PostgreSQL client for Rust. It speaks the PostgreSQL protocol, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The program on this page runs with tokio-postgres 0.7.19 and Rust 1.100 against SereneDB 26.12.1.

## Dependencies

Add to your `Cargo.toml`:

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }
tokio-postgres = "0.7.19"
```

## Connect

```rust
use tokio_postgres::NoTls;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (client, connection) = tokio_postgres::connect(
        "host=localhost port=7890 dbname=postgres user=postgres", NoTls
    ).await?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {}", e);
        }
    });
```

`connect` takes the keyword form, as above, or a URI: `postgresql://postgres@localhost:7890/postgres`. A server you reach from another machine needs a password, as `password=...` or after the user name in the URI. [Connect](../../get-started/connect.md#connection-strings) lists the other settings. `NoTls` connects without TLS; for TLS, pass a connector from `postgres-native-tls` or `tokio-postgres-rustls` instead.

The `connection` future does the network I/O, so it runs on a task of its own while `client` sends the queries.

## Create a table and insert data

```rust
    client.execute(
        "CREATE TABLE IF NOT EXISTS articles (
            id INTEGER PRIMARY KEY,
            title TEXT,
            views INTEGER
        )", &[]
    ).await?;

    client.execute(
        "INSERT INTO articles VALUES ($1, $2, $3)",
        &[&1i32, &"Introduction to Vector Search", &4200i32],
    ).await?;
```

A parameter's Rust type has to match the column type: `i32` for `INTEGER`, `i64` for `BIGINT`, `&str` or `String` for `TEXT`.

## Query

```rust
    let rows = client.query(
        "SELECT title, views FROM articles ORDER BY views DESC", &[]
    ).await?;

    for row in &rows {
        let title: &str = row.get(0);
        let views: i32 = row.get(1);
        println!("{title} -- {views} views");
    }

    Ok(())
}
```

Output:

```text
Introduction to Vector Search -- 4200 views
```

## Differences from PostgreSQL

- `transaction.transaction()` and `transaction.savepoint(name)` fail, because they need `SAVEPOINT` and SereneDB has no `SAVEPOINT`. Keep one transaction per unit of work.
- `LISTEN` and `NOTIFY` are not supported.
- A portal read a page at a time with `query_portal` is closed by any other statement run on the same connection: read it to its end first, or run the other statements on another connection.
