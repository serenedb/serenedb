---
redirect_from:
    - /docs/clients/java
title: "Connect to SereneDB from Java (JDBC)"
sidebar_label: Java
description: "Connect to SereneDB from Java with the PostgreSQL JDBC driver: the JDBC URL, a first query and its output, the tested version, bulk loads with CopyManager, and the known limits."
sidebar_position: 2
split: page
---

# Connect to SereneDB from Java (JDBC)

SereneDB works with the standard [PostgreSQL JDBC driver](https://jdbc.postgresql.org/). The driver speaks the PostgreSQL protocol, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The example on this page runs with driver 42.7.15 on Java 21 against SereneDB 26.12.1. Support is partial: savepoints fail, and a result read a page at a time closes when another statement runs on its connection. [Differences from PostgreSQL](#differences-from-postgresql) has the details.

## Install

Download the driver:

```sh
wget https://jdbc.postgresql.org/download/postgresql-42.7.15.jar
```

Add it to your classpath, or include it as a Maven/Gradle dependency:

```xml
<dependency>
    <groupId>org.postgresql</groupId>
    <artifactId>postgresql</artifactId>
    <version>42.7.15</version>
</dependency>
```

## Connect

```java
import java.sql.*;

String url = "jdbc:postgresql://localhost:7890/postgres?user=postgres";
Connection conn = DriverManager.getConnection(url);
```

The JDBC URL is `jdbc:postgresql://<host>:<port>/<database>`, with other settings after the `?`. A server you reach from another machine needs a password: add `&password=...` to the URL, or pass the user and the password as the second and third arguments of `getConnection`. [Connect](../../get-started/connect.md#connection-strings) lists the settings the server accepts.

## Create a table and insert data

```java
try (Statement stmt = conn.createStatement()) {
    stmt.execute("""
        CREATE TABLE IF NOT EXISTS articles (
            id INTEGER PRIMARY KEY,
            title TEXT,
            views INTEGER
        )
    """);
}

try (PreparedStatement ps = conn.prepareStatement(
        "INSERT INTO articles VALUES (?, ?, ?)")) {
    ps.setInt(1, 1);
    ps.setString(2, "Introduction to Vector Search");
    ps.setInt(3, 4200);
    ps.executeUpdate();
}
```

## Query

```java
try (Statement stmt = conn.createStatement();
     ResultSet rs = stmt.executeQuery(
         "SELECT title, views FROM articles ORDER BY views DESC")) {
    while (rs.next()) {
        System.out.printf("%s -- %d views%n",
            rs.getString("title"), rs.getInt("views"));
    }
}
```

Output:

```text
Introduction to Vector Search -- 4200 views
```

The driver's `DatabaseMetaData` calls that tools use to list objects, such as `getTables`, `getColumns`, `getPrimaryKeys` and `getIndexInfo`, return SereneDB's tables, columns, keys and indexes.

## Bulk loading with COPY

Use the `CopyManager` for large imports:

```java
import org.postgresql.copy.CopyManager;
import org.postgresql.core.BaseConnection;

CopyManager cm = new CopyManager((BaseConnection) conn);
FileReader reader = new FileReader("movies.csv");
cm.copyIn("COPY articles FROM STDIN WITH (FORMAT CSV, HEADER TRUE)", reader);
```

## Differences from PostgreSQL

- `conn.setSavepoint()` fails, because SereneDB has no `SAVEPOINT`.
- `setFetchSize` works inside a transaction, as with PostgreSQL, until another statement runs on the same connection: that closes the open result set, and its next fetch fails with SQLSTATE `22023`.

## Cleanup

```java
conn.close();
```
