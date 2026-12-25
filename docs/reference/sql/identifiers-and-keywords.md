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

A quoted identifier can hold any text, such as spaces, punctuation or a keyword. Write a double quote inside it twice. An empty quoted identifier is refused. Single quotes write a string constant.

<SqlLogicTest id="reference/sql/identifiers-and-keywords/quoted" />

In a qualified name such as `shop.public.orders`, each part is folded or quoted on its own.

## Case sensitivity {#rules-for-case-sensitivity}

### Keywords and function names

Keywords and function names match regardless of case, so these two queries are the same:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/keywords_case" />

The output column is `cosineofpi`, since the unquoted alias folds to lowercase.

### Table and column names {#case-sensitivity-of-identifiers}

The names of tables, columns, schemas and other objects follow these rules:

- An unquoted name folds to lowercase: `CREATE TABLE Customers` creates `customers`, and `FROM CUSTOMERS` finds it.
- A quoted name keeps its case and matches only that spelling.
- Folding changes only the ASCII letters `A` to `Z`.
- Inside one query, table aliases, CTEs and windows match regardless of case. Of two that differ only in case, the exact spelling is taken.

The schemas and tables of an attached PostgreSQL or ClickHouse database are also found under a name in another case, quoted or not.

A table created with a quoted name needs the quotes in every query:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/quoted_case" />

A table created without quotes is not found under a quoted name that keeps capitals:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/unquoted_case" />

Letters outside ASCII keep their case: `ÜBERSICHT` becomes `Übersicht`.

<SqlLogicTest id="reference/sql/identifiers-and-keywords/ascii_folding" />

The output columns of subqueries, views and files follow the same rules, so a column named `Total` needs quotes:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/query_columns" />

Two columns whose names differ only in case are both reachable:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/exact_case_first" />

<a id="disabling-preserving-cases"></a>

### Keep the case of unquoted names

The `preserve_identifier_case` [setting](../settings.md) decides how unquoted names fold:

- `lowercase`, the default, folds them to lowercase.
- `preserve_case` keeps the case they are written in, and the name then matches only in that case.
- `uppercase` folds them to uppercase.

`true` and `false` are accepted as `preserve_case` and `lowercase`. `SHOW` gives the value in use:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/show_setting" />

With `preserve_case`, a name written with capitals keeps them:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/preserve_case" />

The system catalogs have lowercase names, so with `uppercase` they need quotes, as in `"pg_class"`. With `uppercase`, the columns of a view, a subquery, a `WITH` query, a `VALUES` list or a table function such as `sdb_tables()` match in any case, and one spelled exactly as written comes first; the columns of a table match only in the case they have.

### Keys in nested values {#case-sensitivity-of-keys-in-nested-data-structures}

The keys of a `MAP` are case-sensitive, so the key `A` does not find the key `a`:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/map_keys" />

The field names of a `STRUCT` and the tags of a `UNION` match regardless of case:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/struct_keys" />

<a id="handling-conflicts"></a>

A struct with two fields whose names differ only in case is refused:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/key_conflict" />

## Keywords

A keyword is a word with a meaning in SQL, such as `SELECT` or `ORDER`. `pg_get_keywords()` lists all of them, with a category in `catcode`:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/categories" />

- Keywords of categories `C` and `U` can be names without quotes.
- Keywords of categories `R` and `T` are reserved: as a name, they need double quotes.

### Reserved keywords {#reserved-keywords}

A reserved keyword needs double quotes to name a table, a column or any other object. An output column name after `AS` can be any keyword:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/reserved_names" />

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

A query result can have several columns with the same name, such as the two `id` columns of a join, and keeps them as they are, as in PostgreSQL. `CREATE TABLE ... AS` stores such a result with a number added to the repeated name:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/duplicates" />

## Database names {#database-names}

- Database names follow the rules for identifiers: `CREATE DATABASE Sales` creates `sales`.
- `temp` is the name of the database that holds temporary objects, and no other database can take it.

<SqlLogicTest id="reference/sql/identifiers-and-keywords/temp_name" />

[`sdb_databases()`](../system-catalogs/sdb-functions.md#sdb_databases) lists the databases, `temp` among them:

<SqlLogicTest id="reference/sql/identifiers-and-keywords/temp_database" />
