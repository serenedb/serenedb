---
title: "Connect to SereneDB from Ruby (pg)"
sidebar_label: Ruby
description: "Connect to SereneDB from Ruby with the pg gem: the connection string, a first query and its output, the tested version, and what differs from PostgreSQL."
sidebar_position: 9
split: page
---

# Connect to SereneDB from Ruby (pg)

SereneDB works with [pg](https://github.com/ged/ruby-pg), the Ruby interface to PostgreSQL. The gem speaks the PostgreSQL protocol through libpq, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The example on this page runs with pg 1.7.1 on Ruby 3.4 and SereneDB 26.12.1.

## Install

The gem builds against libpq, so install its headers first. On Debian and Ubuntu:

```sh
sudo apt install libpq-dev build-essential
gem install pg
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
