---
redirect_from:
    - /docs/clients/csharp
title: "Connect to SereneDB from C# (Npgsql)"
sidebar_label: "C#"
description: "Connect to SereneDB from C# and .NET with Npgsql: the connection string, a first query and its output, tested versions and differences from PostgreSQL."
sidebar_position: 6
split: page
---

# Connect to SereneDB from C# (Npgsql)

SereneDB works with [Npgsql](https://www.npgsql.org/), the open-source .NET data provider for PostgreSQL. It speaks the PostgreSQL protocol, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The program on this page runs against SereneDB 26.12.1 with Npgsql 11.0.0 on .NET 10, and with Npgsql 8.0.4 on .NET 8. Npgsql 11 requires .NET 10, so on .NET 8 `dotnet add package Npgsql` fails until you pick an older version, as in `dotnet add package Npgsql --version 8.0.4`.

## Install

```sh
dotnet new console -o SereneDemo
cd SereneDemo
dotnet add package Npgsql
```

The code below goes into `Program.cs`, and `dotnet run` runs it.

## Connect

```csharp
using Npgsql;

var connString = "Host=localhost;Port=7890;Database=postgres;Username=postgres";
await using var dataSource = NpgsqlDataSource.Create(connString);
```

The connection string is a list of `Key=Value` pairs separated by semicolons. A server you reach from another machine needs a password: add `Password=...`. [Connect](../../get-started/connect.md#connection-strings) lists the settings the server accepts.

The data source keeps a pool of connections, and each command below takes one from it.

## Create a table and insert data

```csharp
await using var createCmd = dataSource.CreateCommand("""
    CREATE TABLE IF NOT EXISTS articles (
        id INTEGER PRIMARY KEY,
        title TEXT,
        views INTEGER
    )
""");
await createCmd.ExecuteNonQueryAsync();

await using var insertCmd = dataSource.CreateCommand(
    "INSERT INTO articles VALUES ($1, $2, $3)");
insertCmd.Parameters.AddWithValue(1);
insertCmd.Parameters.AddWithValue("Introduction to Vector Search");
insertCmd.Parameters.AddWithValue(4200);
await insertCmd.ExecuteNonQueryAsync();
```

## Query

```csharp
await using var readCmd = dataSource.CreateCommand(
    "SELECT title, views FROM articles ORDER BY views DESC");
await using var reader = await readCmd.ExecuteReaderAsync();
while (await reader.ReadAsync()) {
    Console.WriteLine($"{reader.GetString(0)} -- {reader.GetInt32(1)} views");
}
```

Output:

```text
Introduction to Vector Search -- 4200 views
```

## Differences from PostgreSQL

- SereneDB has no `SAVEPOINT`, so savepoints fail. `transaction.Save(name)` returns, because Npgsql sends the `SAVEPOINT` together with the next command, and that command fails with SQLSTATE `42601` and breaks the connection, so the open transaction is lost. Keep one transaction per unit of work.
- `LISTEN` and `NOTIFY` are not supported.
