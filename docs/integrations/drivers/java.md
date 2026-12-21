---
redirect_from:
    - /docs/clients/java
title: "Connect to SereneDB from Java (JDBC)"
sidebar_label: Java
description: "Connect to SereneDB from Java with the PostgreSQL JDBC driver. Add the Maven dependency, run queries and bulk-load CSV files with CopyManager."
sidebar_position: 2
split: page
---

# Connect to SereneDB from Java (JDBC)

SereneDB works with the standard [PostgreSQL JDBC driver](https://jdbc.postgresql.org/).

## Install

Download the driver:

```sh
wget https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
```

Add it to your classpath, or include it as a Maven/Gradle dependency:

```xml
<dependency>
    <groupId>org.postgresql</groupId>
    <artifactId>postgresql</artifactId>
    <version>42.7.4</version>
</dependency>
```

## Connect

```java
import java.sql.*;

String url = "jdbc:postgresql://localhost:7890/postgres?user=postgres";
Connection conn = DriverManager.getConnection(url);
```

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
        System.out.printf("%s — %d views%n",
            rs.getString("title"), rs.getInt("views"));
    }
}
```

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
