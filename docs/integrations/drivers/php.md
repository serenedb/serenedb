---
title: "Connect to SereneDB from PHP (PDO)"
sidebar_label: PHP
description: "Connect to SereneDB from PHP with PDO and its PostgreSQL driver. Install the extension, insert rows with prepared statements and read results."
sidebar_position: 8
split: page
---

# Connect to SereneDB from PHP (PDO)

SereneDB works with PHP's [PDO](https://www.php.net/manual/en/book.pdo.php) and its PostgreSQL driver, [PDO_PGSQL](https://www.php.net/manual/en/ref.pdo-pgsql.php).

## Install

PDO_PGSQL is a PHP extension. On Debian and Ubuntu, the `php-pgsql` package provides it:

```sh
sudo apt install php-cli php-pgsql
```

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
    echo "{$row['title']} — {$row['views']} views\n";
}
```

## Cleanup

```php
$stmt = null;
$pdo = null;
```
