---
redirect_from:
    - /docs/clients/datagrip
title: "Connect DataGrip to SereneDB (PostgreSQL)"
sidebar_label: DataGrip
description: "Add SereneDB to JetBrains DataGrip as a PostgreSQL data source: the connection details, a first query and its output, the tested version, and the known limits."
sidebar_position: 3
split: page
---

# Connect DataGrip to SereneDB (PostgreSQL)

[DataGrip](https://www.jetbrains.com/datagrip/) is a JetBrains IDE for databases. It connects to SereneDB using the PostgreSQL driver, the PostgreSQL JDBC driver that DataGrip downloads for its PostgreSQL data sources, so SereneDB is added as a PostgreSQL data source on SereneDB's port `7890`.

SereneDB is tested with DataGrip 2024.2.2. Support is partial: SQL that SereneDB does not support fails in the console as it does in any client, as [Known limits](#known-limits) lists.

## Setup

1. Download and install [DataGrip](https://www.jetbrains.com/datagrip/download/)
2. Click the **+** icon or press **Cmd/Ctrl+N** to add a new Data Source
3. Select **PostgreSQL**
4. Enter the connection details:

| Field | Value |
|---|---|
| Host | `localhost` |
| Port | `7890` |
| User | `postgres` |
| Database | `postgres` |
| Password | leave empty for a local server; otherwise use **User & Password** with the [role password](../../operate/security/client-authentication.md) |

5. Click **Test Connection** to verify, then **OK**

6. In the Schemas tab, check **All schemas** to see the full database structure

The **URL** field shows the same settings as a JDBC URL, `jdbc:postgresql://localhost:7890/postgres`. You can paste a URL there instead of filling in the fields; [Connect](../../get-started/connect.md#connection-strings) lists the settings the server accepts.

## First query

Right-click the data source, choose **New > Query Console**, and run:

```sql
SELECT version();
```

The result grid shows one row:

```text
PostgreSQL 18.6 (SereneDB 26.12.1)
```

The version string names the PostgreSQL version SereneDB reports to clients, and the SereneDB release in parentheses.

## Features

- Explore tables and schemas in the Database Explorer
- View and modify table data directly
- Write and run SQL in the Database Console with auto-complete and refactoring

The Database Explorer lists objects through the JDBC driver's metadata calls, which return SereneDB's tables, columns, primary keys and indexes.

## Known limits

- Statements that SereneDB does not support fail in the console with an error: `SAVEPOINT`, `DECLARE ... CURSOR`, `SELECT ... FOR UPDATE`, `GENERATED ... AS IDENTITY` columns, `LISTEN` and `NOTIFY`.
- With auto-commit off, a result that the console reads a page at a time is closed by any other statement run on the same connection, and its next page fails with SQLSTATE `22023`. Scroll to the end of the result first, or open another console for the other statement.
