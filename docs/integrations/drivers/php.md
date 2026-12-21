---
title: "Connect to SereneDB from PHP (PDO_PGSQL)"
sidebar_label: PHP
description: "Connect to SereneDB from PHP with PDO and its PostgreSQL driver: the DSN, a first query and its output, the tested version, and what differs from PostgreSQL."
sidebar_position: 8
split: page
---

# Connect to SereneDB from PHP (PDO_PGSQL)

SereneDB works with PHP's [PDO](https://www.php.net/manual/en/book.pdo.php) and its PostgreSQL driver, [PDO_PGSQL](https://www.php.net/manual/en/ref.pdo-pgsql.php). The driver speaks the PostgreSQL protocol, so it connects to SereneDB as it does to a PostgreSQL server, on SereneDB's port `7890`.

The example on this page runs with PHP 8.5.4 and the `php-pgsql` package of Ubuntu 26.04, against SereneDB 26.12.1.

## Install

PDO_PGSQL is a PHP extension. On Debian and Ubuntu, the `php-pgsql` package provides it:

```sh
sudo apt install php-cli php-pgsql
```

`php -m | grep pdo_pgsql` prints `pdo_pgsql` once the extension is loaded.

## Connect

```php
<?php
$pdo = new PDO(
    'pgsql:host=localhost;port=7890;dbname=postgres',
    'postgres',
    null,
    [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
);
```

The first argument is the DSN: `pgsql:` followed by `name=value` pairs separated by semicolons. The user and the password are the second and third arguments. A local server needs no password, so the example passes `null`; a server you reach from another machine needs the [role password](../../operate/security/client-authentication.md). [Connect](../../get-started/connect.md#connection-strings) lists the other connection settings.

`PDO::ERRMODE_EXCEPTION` makes every failed statement throw a `PDOException` that carries the SQLSTATE, instead of returning `false`.

## Create a table and insert data

```php
$pdo->exec('
    CREATE TABLE IF NOT EXISTS articles (
        id INTEGER PRIMARY KEY,
        title TEXT,
        views INTEGER
    )
');

$stmt = $pdo->prepare('INSERT INTO articles VALUES (?, ?, ?)');
$stmt->execute([1, 'Introduction to Vector Search', 4200]);
```

## Query

```php
$stmt = $pdo->query('SELECT title, views FROM articles ORDER BY views DESC');
while ($row = $stmt->fetch(PDO::FETCH_ASSOC)) {
    echo "{$row['title']} -- {$row['views']} views\n";
}
```

Output:

```text
Introduction to Vector Search -- 4200 views
```

## Cleanup

```php
$stmt = null;
$pdo = null;
```

PDO closes the connection once no variable refers to it or to a statement made from it.

## Differences from PostgreSQL

- `SAVEPOINT` is not supported, so nested transactions fail, in plain SQL and in frameworks that build them on savepoints. Keep one transaction per unit of work.
- `LISTEN` and `NOTIFY` are not supported.
- `DECLARE ... CURSOR` is not supported. Page through large results with `LIMIT` and a key.
