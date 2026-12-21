---
redirect_from:
    - /docs/clients/dbeaver
title: "Connect to SereneDB from DBeaver"
sidebar_label: DBeaver
description: "Connect DBeaver Community to SereneDB through the PostgreSQL driver: the connection details, a first query and its output, the tested version, and the known limits."
sidebar_position: 2
split: page
---

# Connect to SereneDB from DBeaver

[DBeaver Community](https://dbeaver.io/) is a free universal database tool. It connects to SereneDB using the PostgreSQL driver, the PostgreSQL JDBC driver that DBeaver downloads for its PostgreSQL connections, on SereneDB's port `7890`.

SereneDB is tested with DBeaver Community 24.2.2. Support is partial: SQL that SereneDB does not support fails in the editor as it does in any client, as [Known limits](#known-limits) lists.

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

The results panel shows one row:

```text
PostgreSQL 18.6 (SereneDB 26.12.1)
```

The version string names the PostgreSQL version SereneDB reports to clients, and the SereneDB release in parentheses.

## Features

- Browse schemas, tables and columns in the Database Navigator
- View and edit table data in the Data tab
- Write and execute SQL queries in the SQL Editor with auto-complete
- Visualize table relationships with ER diagrams

The Database Navigator lists objects through the JDBC driver's metadata calls, which return SereneDB's tables, columns, primary keys and indexes.

## Known limits

- Statements that SereneDB does not support fail in the SQL Editor with an error: `SAVEPOINT`, `DECLARE ... CURSOR`, `SELECT ... FOR UPDATE`, `GENERATED ... AS IDENTITY` columns, `LISTEN` and `NOTIFY`.
- In manual-commit mode, a result that DBeaver reads a page at a time is closed by any other statement run on the same connection, and its next page fails with SQLSTATE `22023`. Fetch the whole result first, or run the other statement in a separate connection.
