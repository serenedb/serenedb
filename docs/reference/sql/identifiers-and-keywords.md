---
redirect_from:
- /docs/compatibility/keywords_and_identifiers
title: "Identifiers: case, quotes, reserved keywords"
sidebar_label: Identifiers and keywords
description: "How SereneDB reads names in SQL: unquoted names fold to lowercase, double quotes keep the case and allow any character, and reserved keywords need quotes."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

An identifier is the name of a table, column, schema or other object in SQL. SereneDB folds an unquoted identifier to lowercase and keeps a quoted one, written in double quotes, exactly as it is.

<SqlLogicTest id="reference/sql/identifiers-and-keywords/folding" />

`Products`, `PRODUCTS` and `products` name the same table. `"Unit Price"` needs its quotes, since it holds a space and capital letters.

## Identifiers {#identifiers}

An unquoted identifier follows three rules:

- It starts with a letter, an underscore `_` or a non-ASCII character such as `é`.
- The characters after the first can also be digits and dollar signs `$`.
- It is not a [reserved keyword](#reserved-keywords).

<SqlLogicTest id="reference/sql/identifiers-and-keywords/unquoted" />

Unicode spaces, such as the no-break space in text copied from a web page, separate words as an ASCII space does, where PostgreSQL reads them as letters of a name. Inside quotes they are part of the text.

A quoted identifier can hold any text, such as spaces, punctuation or a keyword. Write a double quote inside it twice. An empty quoted identifier is refused. Single quotes write a string constant. `U&"caf\00E9"` is the name `café`, written with [Unicode escapes](types/index.md#unicode-escape-string-literals).

<SqlLogicTest id="reference/sql/identifiers-and-keywords/quoted" />

In a qualified name such as `shop.public.orders`, each part is folded or quoted on its own.

## Case sensitivity {#rules-for-case-sensitivity}

### Keywords and function names

Keywords and function names match regardless of case, so these two queries are the same:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/keywords_case" />

The output column is `cosineofpi`, since the unquoted alias folds to lowercase.

<a id="disabling-preserving-cases"></a>

<a id="keep-the-case-of-unquoted-names"></a>

### Table and column names {#case-sensitivity-of-identifiers}

The names of tables, columns, schemas and other objects follow these rules:

- An unquoted name folds to lowercase: `CREATE TABLE Customers` creates `customers`.
- A quoted name keeps its case: `CREATE TABLE "Customers"` creates `Customers`.
- Folding changes only the ASCII letters `A` to `Z`.

Names that differ only in case are different names, so `customers` and `"Customers"` can be two tables:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/quoted_case" />

Letters outside ASCII keep their case: `ÜBERSICHT` becomes `Übersicht`.

<SqlLogicTest id="reference/sql/identifiers-and-keywords/ascii_folding" />

### Names in queries {#columns-in-queries}

A query looks for a name in two steps:

1. It looks for the exact name, as PostgreSQL does. For a column that is the `FROM` clause of the query, then the outer queries, then the parameters of the function. For a table, a function or a type it is the `search_path`.
2. Only when nothing has the exact name, it looks in the same places again and ignores case. Quotes make no difference in this step.

So a query finds the names that a file or another database brings, such as `UserId`, however it writes them. The result shows each name as it is saved:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/query_columns" />

A name that can mean two things is an error in two cases:

- Several names differ from it only in case, and none is the exact one. Write the one you mean as it is saved, in quotes:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/several_spellings" />

- The exact name belongs to an outer query or is a parameter, and a column of the query itself differs from it only in case. Add the name of the table or the function, or write the column as it is saved:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/subquery_column" />

These rules hold for all names of a query: columns, fields, tables, schemas, servers, functions, types and parameters, also the parameters of lambdas, the names of arguments, as in `f(userid => 1)`, and the variables, labels and properties in [`GRAPH_TABLE`](./select/graph-table.md). Options that name columns, such as `PARTITION_BY`, follow them too. `UNION BY NAME`, `INSERT ... BY NAME` and files read together match columns that differ only in case, and keep the first spelling.

Only the exact name matches in these places:

- Statements that create, change or drop an object, or change the rights on it, such as `CREATE`, `ALTER`, `DROP`, `COMMENT` and `GRANT`. So `DROP TABLE IF EXISTS users` leaves a table `"Users"` alone.
- Names in a string, such as `'users'::regclass` and `nextval('ids')`.
- `NATURAL JOIN`, which joins the columns of the same name.

### Keys in nested values {#case-sensitivity-of-keys-in-nested-data-structures}

The keys of a `MAP` are case-sensitive, so the key `A` does not find the key `a`:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/map_keys" />

The field names of a `STRUCT` follow the [rules for names in queries](#columns-in-queries). A key given as a string, also the tag of a `UNION`, matches only that spelling:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/struct_keys" />

<a id="handling-conflicts"></a>

A struct can have fields whose names differ only in case. Two fields of the same name are refused:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/key_conflict" />

## Keywords

A keyword is a word with a meaning in SQL, such as `SELECT` or `ORDER`. `pg_get_keywords()` lists all of them, with a category in `catcode`:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/categories" />

- Keywords of categories `C` and `U` can be names without quotes.
- Keywords of categories `R` and `T` are reserved: as a name, they need double quotes.

### Reserved keywords {#reserved-keywords}

A reserved keyword needs double quotes to name a table, a column or any other object. An output column name after `AS` can be any keyword:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/reserved_names" />

Without quotes, `current_user`, `session_user`, `system_user`, `current_role`, `current_catalog`, `current_schema`, `current_date`, `current_time`, `current_timestamp`, `localtime` and `localtimestamp` always call the function of that name, also where a column has the name, while `user` is the column `user` where there is one and the current role otherwise.

Without `AS`, an output column name must be an identifier or a keyword PostgreSQL allows there, a bare label. Reserved keywords are not bare labels, and neither are a few others, such as the interval units `day` and `year`, so `SELECT d + 1 day` is a syntax error rather than a column named `day`:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/bare_labels" />

All reserved keywords, by category:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/reserved" />

These reserved keywords can be unquoted names in PostgreSQL, so a table or column named after one of them needs quotes in SereneDB:

- `anti`
- `asof`
- `by`
- `describe`
- `glob`
- `lambda`
- `match_recognize`
- `pivot`
- `pivot_longer`
- `pivot_wider`
- `positional`
- `qualify`
- `semi`
- `show`
- `summarize`
- `unpack`
- `unpivot`

## Length of names

SereneDB keeps names of any length in full. `max_identifier_length` shows 63 for PostgreSQL clients that read it:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/long_names" />

## Duplicate column names {#duplicate-identifiers}

A query result can have several columns with the same name, such as the two `id` columns of a join, and keeps them as they are, as in PostgreSQL. `CREATE TABLE ... AS` and `CREATE VIEW` add a number to the repeated name:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/duplicates" />

## Database names {#database-names}

Database names follow the rules for identifiers: `CREATE DATABASE Sales` creates `sales`. Databases and [foreign servers](./statements/create-server.md#server-names) share one set of names, so a database cannot have the name of a server.
