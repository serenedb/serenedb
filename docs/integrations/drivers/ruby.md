---
title: "Connect to SereneDB from Ruby (pg gem)"
sidebar_label: Ruby
description: "Connect to SereneDB from Ruby with the pg gem. Install the gem, insert rows with bind parameters and read query results."
sidebar_position: 9
split: page
---

# Connect to SereneDB from Ruby (pg gem)

SereneDB works with [pg](https://github.com/ged/ruby-pg), the Ruby interface to PostgreSQL. The gem speaks the PostgreSQL protocol through libpq, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The example on this page runs with pg 1.7.1 on Ruby 3.4 and SereneDB 26.12.1.

## Install

```sh
gem install pg
```

pg 1.7.1 comes precompiled, with its own libpq, for Ruby 3.1 to 4.0 on Linux and macOS (x86-64 and ARM64) and on x86-64 Windows. On another platform or Ruby version, the gem builds from source and needs the libpq headers and a compiler. On Debian and Ubuntu, install them first:

```sh
sudo apt install libpq-dev build-essential
```

## Connect

```ruby
require 'pg'

conn = PG::Connection.new(host: 'localhost', port: 7890, dbname: 'postgres', user: 'postgres')
```

`PG.connect` also takes the settings as one connection string, in URI or keyword form:

```ruby
conn = PG.connect('postgresql://postgres@localhost:7890/postgres')
```

A server you reach from another machine needs a password: add `password:` to the hash, or put it after the user name in the URI (`postgresql://app:secret@db.example.com:7890/shop`). [Connect](../../get-started/connect.md#connection-strings) lists the other settings a connection string takes.

## Create a table and insert data

```ruby
conn.exec(<<~SQL)
  CREATE TABLE IF NOT EXISTS articles (
    id INTEGER PRIMARY KEY,
    title TEXT,
    views INTEGER
  )
SQL

conn.exec_params(
  'INSERT INTO articles VALUES ($1, $2, $3)',
  [1, 'Introduction to Vector Search', 4200]
)
```

`exec_params` sends the values separately from the SQL, so they need no quoting or escaping.

## Query

```ruby
conn.exec('SELECT title, views FROM articles ORDER BY views DESC').each do |row|
  puts "#{row['title']} -- #{row['views']} views"
end
```

Output:

```text
Introduction to Vector Search -- 4200 views
```

Each row is a hash keyed by column name, and its values are strings unless you set a type map on the connection.

## Cleanup

```ruby
conn.close
```

## Differences from PostgreSQL

- `SAVEPOINT` is not supported, so nested transactions fail, in plain SQL and in libraries that build them on savepoints. Keep one transaction per unit of work.
- `LISTEN` and `NOTIFY` are not supported.
- `DECLARE ... CURSOR` is not supported. Page through large results with `LIMIT` and a key, or read them a row at a time with `conn.send_query` followed by `conn.set_single_row_mode`.
