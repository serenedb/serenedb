---
title: "Connect to SereneDB from Ruby (pg gem)"
sidebar_label: Ruby
description: "Connect to SereneDB from Ruby with the pg gem. Install the gem, insert rows with bind parameters and read query results."
sidebar_position: 9
split: page
---

# Connect to SereneDB from Ruby (pg gem)

SereneDB works with [pg](https://github.com/ged/ruby-pg), the Ruby interface to PostgreSQL.

## Install

```sh
gem install pg
```

## Connect

```ruby
require 'pg'

conn = PG::Connection.new(host: 'localhost', port: 7890, dbname: 'postgres', user: 'postgres')
```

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

## Query

```ruby
conn.exec('SELECT title, views FROM articles ORDER BY views DESC').each do |row|
  puts "#{row['title']} — #{row['views']} views"
end
```

## Cleanup

```ruby
conn.close
```
