---
redirect_from:
    - /docs/clients/python
title: "Connect to SereneDB from Python (psycopg)"
sidebar_label: Python
description: "Connect to SereneDB from Python with psycopg 3, psycopg2 or SQLAlchemy: install the driver, run queries and see what differs from PostgreSQL."
sidebar_position: 1
split: page
---

# Connect to SereneDB from Python (psycopg)

SereneDB works with [psycopg](https://www.psycopg.org/), Python's most popular PostgreSQL adapter. Both psycopg 3 and psycopg2 are supported.

## Install

```sh
pip install "psycopg[binary]"
```

## Connect

```python
import psycopg

conn = psycopg.connect("host=localhost port=7890 dbname=postgres user=postgres")
```

## Create a table and insert data

```python
with conn.cursor() as cur:
    cur.execute("""
        CREATE TABLE IF NOT EXISTS articles (
            id INTEGER PRIMARY KEY,
            title TEXT,
            views INTEGER
        )
    """)
    cur.execute(
        "INSERT INTO articles VALUES (%s, %s, %s)",
        (1, "Introduction to Vector Search", 4200)
    )
    conn.commit()
```

## Query

```python
with conn.cursor() as cur:
    cur.execute("SELECT title, views FROM articles ORDER BY views DESC")
    for row in cur:
        print(row)
```

## Using psycopg2

psycopg2 is also supported:

```sh
pip install psycopg2-binary
```

```python
import psycopg2

conn = psycopg2.connect("host=localhost port=7890 dbname=postgres user=postgres")

with conn.cursor() as cur:
    cur.execute(
        "INSERT INTO articles VALUES (%s, %s, %s)",
        (1, "Introduction to Vector Search", 4200)
    )
    conn.commit()
```

## Cleanup

```python
conn.close()
```

## SQLAlchemy

[SQLAlchemy](https://www.sqlalchemy.org/) works with its psycopg2 dialect:

```sh
pip install sqlalchemy psycopg2-binary
```

```python
from sqlalchemy import create_engine, text

engine = create_engine("postgresql+psycopg2://postgres@localhost:7890/postgres")

with engine.connect() as conn:
    print(conn.execute(text("SELECT count(*) FROM articles")).scalar_one())
```

Tables from `create_all()`, ORM sessions and reflection with `inspect()` work. Upserts with `insert(...).on_conflict_do_update()` work too, and an `Integer` primary key gets its values from a `SERIAL` column.

These fail, because SereneDB lacks the statement they need:

- `Session.begin_nested()`, which needs `SAVEPOINT`
- `with_for_update()`, which needs `SELECT ... FOR UPDATE`
- `Identity()` columns, which need `GENERATED ... AS IDENTITY`
- `stream_results`, which needs `DECLARE ... CURSOR`

The psycopg dialect (`postgresql+psycopg://`) connects only with `use_native_hstore=False`, and `inspect(engine).get_columns()` fails with it.

## Differences from PostgreSQL

- A `conn.transaction()` block inside another one fails, because the inner
  block needs a savepoint and SereneDB has no `SAVEPOINT`. Keep one
  transaction per unit of work.
- Named cursors (`conn.cursor(name=...)`) fail, because `DECLARE ... CURSOR`
  is not supported. Read large results with `cur.stream(query)` in psycopg 3,
  or page through them with `LIMIT` and a key.
- `LISTEN` and `NOTIFY` are not supported.
- psycopg sends a Python list of floats as `DOUBLE[]`. Cast it to the column
  type when you compare it with a vector column:
  `ORDER BY embedding <-> %s::FLOAT[768]`.

## LangChain

For LangChain applications, SereneDB ships a vector store integration that builds on psycopg 3: see [langchain-serenedb](../langchain/index.md).
