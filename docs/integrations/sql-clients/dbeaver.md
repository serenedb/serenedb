---
redirect_from:
    - /docs/clients/dbeaver
title: "Connect DBeaver to SereneDB (PostgreSQL)"
sidebar_label: DBeaver
description: "Connect DBeaver Community to SereneDB through the PostgreSQL driver. Enter the connection details, then browse schemas and run SQL in the editor."
sidebar_position: 2
split: page
---

# Connect DBeaver to SereneDB (PostgreSQL)

[DBeaver Community](https://dbeaver.io/) is a free universal database tool. It connects to SereneDB using the PostgreSQL driver, the PostgreSQL JDBC driver that DBeaver downloads for its PostgreSQL connections, on SereneDB's port `7890`.

Support is partial: in manual-commit mode, rows edited in the Data tab cannot be saved. [Known limits](#known-limits) has the details.

## Setup

1. Download and install [DBeaver Community](https://dbeaver.io/download/)
2. Click **Database > New Database Connection**
3. Select **PostgreSQL**
4. Enter the connection details:

| Field | Value |
|---|---|
| Host | `localhost` |
| Port | `7890` |
| Database | `postgres` |
| Username | `postgres` |
| Password | leave empty for a local server; otherwise the [role password](../../operate/security/client-authentication.md) |

5. Click **Test Connection** to verify, then **Finish**

To paste a connection string instead, switch **Connect by** to **URL** and enter a JDBC URL such as `jdbc:postgresql://localhost:7890/postgres`. [Connect](../../get-started/connect.md#connection-strings) lists the settings the server accepts.

## First query

Select the connection, open **SQL Editor > New SQL script**, and run:

```sql
SELECT version();
```

It returns one row:

```text
PostgreSQL 18.6 (SereneDB 26.12.1)
```

The version string names the PostgreSQL version SereneDB reports to clients, and the SereneDB release in parentheses.

## Features

- Browse schemas, tables and columns in the Database Navigator
- View and edit table data in the Data tab
- Write and execute SQL queries in the SQL Editor with auto-complete
- Visualize table relationships with ER diagrams

## Known limits

- In manual-commit mode, saving rows edited in the Data tab fails with `current transaction is aborted` (SQLSTATE `25P02`): DBeaver sets a `SAVEPOINT` before it saves, and SereneDB has no `SAVEPOINT`. Edit data in auto-commit mode, or with `UPDATE` in the SQL Editor.
- Statements that SereneDB does not support fail in the SQL Editor with an error: `SAVEPOINT`, `DECLARE ... CURSOR`, `SELECT ... FOR UPDATE`, `GENERATED ... AS IDENTITY` columns, `LISTEN` and `NOTIFY`.
- SereneDB keeps one paged result open per connection. In manual-commit mode, a result read a page at a time is closed by any other statement run on the same connection, and fetching its next page fails with SQLSTATE `22023`. Fetch the whole result first, or run the other statement in a separate connection.
