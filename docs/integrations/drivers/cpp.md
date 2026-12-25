---
redirect_from:
    - /docs/clients/cpp
title: "Connect to SereneDB from C++ (libpqxx)"
sidebar_label: C++
description: "Connect to SereneDB from C++ with libpqxx, the C++ client for PostgreSQL. Install it, run SQL from your code and build the client with g++."
sidebar_position: 5
split: page
---

# Connect to SereneDB from C++ (libpqxx)

SereneDB works with [libpqxx](https://pqxx.org/), the official C++ client for PostgreSQL. libpqxx is built on libpq and speaks the PostgreSQL protocol, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The program on this page runs with libpqxx 7.10.0 from Debian 13, built with g++ in C++17 mode, against SereneDB 26.12.1. It passes parameters to `exec` in `pqxx::params`, which needs libpqxx 7.10 or later. With an older version, such as the 6.4.5 of Debian 12, call `txn.exec_params` with the query and the values instead.

## Install

On Debian 13:

```sh
sudo apt install g++ libpqxx-dev
```

## Connect

```cpp
#include <iostream>
#include <pqxx/pqxx>

int main() {
    pqxx::connection conn("host=localhost port=7890 dbname=postgres user=postgres");
```

The constructor takes a connection string in keyword form, as above, or as a URI: `postgresql://postgres@localhost:7890/postgres`. A server you reach from another machine needs a password, as `password=...` or after the user name in the URI. [Connect](../../get-started/connect.md#connection-strings) lists the other settings. A failed connection throws `pqxx::broken_connection`.

## Create a table and insert data

```cpp
    {
        pqxx::work txn(conn);
        txn.exec(R"(
            CREATE TABLE IF NOT EXISTS articles (
                id INTEGER PRIMARY KEY,
                title TEXT,
                views INTEGER
            )
        )");
        txn.exec(
            "INSERT INTO articles VALUES ($1, $2, $3)",
            pqxx::params{1, "Introduction to Vector Search", 4200}
        );
        txn.commit();
    }
```

A connection holds one transaction at a time, so the block ends this one before the query below opens the next.

## Query

```cpp
    pqxx::work txn(conn);
    auto result = txn.exec("SELECT title, views FROM articles ORDER BY views DESC");
    for (auto const& row : result) {
        std::cout << row["title"].as<std::string>()
                  << " -- " << row["views"].as<int>() << " views\n";
    }
}
```

## Build

```sh
g++ -std=c++17 main.cpp -lpqxx -lpq -o client
./client
```

Output:

```text
Introduction to Vector Search -- 4200 views
```

## Differences from PostgreSQL

- `pqxx::subtransaction` fails, because it needs `SAVEPOINT` and SereneDB has no `SAVEPOINT`. Keep one transaction per unit of work.
- `pqxx::stateless_cursor` and other cursor classes fail, because `DECLARE ... CURSOR` is not supported. Page through large results with `LIMIT` and a key, or read them a row at a time with `txn.stream<...>(query)`.
- `LISTEN` and `NOTIFY` are not supported.
