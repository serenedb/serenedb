---
title: "Keywords and Identifiers: quoting and case sensitivity"
sidebar_label: Keywords and Identifiers
description: "How SereneDB treats keywords and identifiers: when to quote a name, how unquoted names fold to lowercase, and which nested keys are case-sensitive."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

## Identifiers

Similarly to other SQL dialects and programming languages, identifiers in SereneDB's SQL are subject to several rules.

-   Unquoted identifiers need to conform to a number of rules:
    -   They must not be a reserved keyword (see [`sdb_keywords()`](../sql/functions/metadata.md#sdb_keywords)), e.g., `SELECT 123 AS SELECT` will fail.
    -   They must not start with a number or special character, e.g., `SELECT 123 AS 1col` is invalid.
    -   They cannot contain whitespaces (including tabs and newline characters).
-   Identifiers can be quoted using double-quote characters (`"`). Quoted identifiers can use any keyword, whitespace or special character, e.g., `"SELECT"` and `" § 🌊 ¶ "` are valid identifiers.
-   Double quotes can be escaped by repeating the quote character, e.g., to create an identifier named `IDENTIFIER "X"`, use `"IDENTIFIER ""X"""`.

### Duplicate Identifiers

In some cases, duplicate identifiers can occur, e.g., column names may conflict when unnesting a nested data structure.
Following PostgreSQL, SereneDB allows duplicate column names in a result and preserves them as-is — they are not renamed or deduplicated.

For example, recursively unnesting a struct whose nested fields repeat a name yields a result with repeated column names:

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_001" />

## Database Names

Database names are subject to the rules for [identifiers](#identifiers).

Additionally, `temp` is the name of SereneDB's internal [database](../sql/functions/metadata.md#sdb_databases) of temporary objects, and no other database can have it.
By default, a database attached from a file is named after its filename without the extension.
The filename `temp.db` (as well as `temp.duckdb`) results in the database name `temp_db`.
To give a database another name, use an alias, e.g.:

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_002" />

## Rules for Case-Sensitivity

### Keywords and Function Names

SQL keywords and function names are case-insensitive in SereneDB.

For example, the following two queries are equivalent:

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_003" />

### Case-Sensitivity of Identifiers

A SereneDB server follows PostgreSQL's rules for the names of tables, columns and other catalog objects:

- An unquoted identifier folds to lowercase: `CREATE TABLE MyTable` creates `mytable`, which `FROM MYTABLE` also finds.
- A quoted identifier keeps its case and matches only that spelling: after `CREATE TABLE "MyTable"`, only `FROM "MyTable"` finds the table, and after `CREATE TABLE MyTable`, `FROM "MyTable"` fails.

Aliases inside one query, such as the output columns of a subquery, match regardless of case.

**Comparison of identifiers:**
Case folding is ASCII-based:
`col_A` and `col_a` are equal but `col_á` is not equal to them.

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_004" />

**Stored names:**
Because unquoted names fold, the column below is stored as `cosineofpi`:

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/preserve_identifier_case/example_005" />

`serenedb shell` follows the same rules as a server. With the `preserve_identifier_case` [configuration option](../configuration/overview.md#configuration-reference) set to `preserve_case`, unquoted names keep the case they are written in and match only in that case. In a [DuckDB database file](../integrations/databases/duckdb-files.md), names match regardless of case, even when quoted.

### Case-Sensitivity of Keys in Nested Data Structures

The keys of `MAP`s are case-sensitive (looking up `A` when the key is `a` finds nothing):

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_006" />

The keys of `UNION`s and `STRUCT`s are case-insensitive:

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_007" />

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_008" />

#### Handling Conflicts

When the same identifier is spelt with different cases within a nested structure, SereneDB raises an error rather than silently picking one. For example:

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/example_009" />

#### Disabling Preserving Cases

With the `preserve_identifier_case` [configuration option](../configuration/overview.md#configuration-reference) set to `lowercase`, the server's default, unquoted identifiers are turned into lowercase:

<SqlLogicTest id="sql/dialect/keywords_and_identifiers/lowercase_identifier_case/example_010" />
