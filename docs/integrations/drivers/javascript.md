---
redirect_from:
    - /docs/clients/javascript
title: "Connect to SereneDB from JavaScript (node-postgres)"
sidebar_label: JavaScript
description: "Connect to SereneDB from Node.js with the pg package (node-postgres): the connection string, a first query and its output, the tested version, and what differs from PostgreSQL."
sidebar_position: 3
split: page
---

# Connect to SereneDB from JavaScript (node-postgres)

SereneDB works with [pg](https://node-postgres.com/) (node-postgres), the standard PostgreSQL client for Node.js. It speaks the PostgreSQL protocol, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The example on this page runs with pg 8.23.1 on Node.js 22 against SereneDB 26.12.1.

## Install

```sh
npm install pg
```

## Connect

The example is an ES module, so `await` works at its top level: save it as `app.mjs` and run it with `node app.mjs`.

```javascript
import pg from 'pg';

const client = new pg.Client({
    host: 'localhost',
    port: 7890,
    database: 'postgres',
    user: 'postgres',
});
await client.connect();
```

`pg.Client` and `pg.Pool` also take the settings as one URI:

```javascript
const client = new pg.Client({
    connectionString: 'postgresql://postgres@localhost:7890/postgres',
});
```

A server you reach from another machine needs a password: add `password` to the options, or put it after the user name in the URI. [Connect](../../get-started/connect.md#connection-strings) lists the other settings.

## Create a table and insert data

```javascript
await client.query(`
    CREATE TABLE IF NOT EXISTS articles (
        id INTEGER PRIMARY KEY,
        title TEXT,
        views INTEGER
    )
`);

await client.query(
    'INSERT INTO articles VALUES ($1, $2, $3)',
    [1, 'Introduction to Vector Search', 4200]
);
```

## Query

```javascript
const res = await client.query(
    'SELECT title, views FROM articles ORDER BY views DESC'
);
for (const row of res.rows) {
    console.log(`${row.title} -- ${row.views} views`);
}
```

Output:

```text
Introduction to Vector Search -- 4200 views
```

## Cleanup

```javascript
await client.end();
```

## Differences from PostgreSQL

- `SAVEPOINT` is not supported, so nested transactions fail, in plain SQL and in libraries that build them on savepoints. Keep one transaction per unit of work.
- `LISTEN` and `NOTIFY` are not supported.
- A result read a page at a time, as `pg-cursor` and `pg-query-stream` read it, is closed by any other statement run on the same connection: read it to its end first, or run the other statements on another connection.
