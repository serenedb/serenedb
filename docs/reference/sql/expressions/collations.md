---
redirect_from:
    - /docs/sql/expressions/collations
title: "COLLATE nocase, noaccent and language order"
sidebar_label: Collations
description: "COLLATE nocase ignores case, noaccent ignores accents and de sorts in German order. Set a collation on one value, a column or every query."
sidebar_position: 6
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import RailroadDiagram from "@site/src/components/RailroadDiagram";
import CollateSyntax from "./collate_diagram.js";

A collation is a set of rules that decides when two strings are equal and how they sort. Text without a collation compares byte by byte, so `'hello'` and `'HELLO'` are different strings. Write `COLLATE` and a collation name after a text value to compare it by that collation's rules:

<RailroadDiagram source={CollateSyntax} production="rrdiagram" />

<SqlLogicTest id="reference/sql/expressions/collations/intro" />

A collation can also belong to a table column or apply to every query on the server. See [Column collations](#column-collations) and [Default collation](#default-collation).

Text without a collation compares and sorts fastest, so give text a collation only where a query needs its rules. A collation can make a sort take up to about five times as long, and a comparison ten times as long or more. On text without accents, `nocase`, `noaccent` and `nfc` cost the least. On text with accented letters, `nocase` costs the least, and `noaccent` and `nfc` cost the most.

<a id="using-collations"></a>

## Collations

| Collation | Description |
| --- | --- |
| `nocase` | Ignores the difference between uppercase and lowercase letters. |
| `noaccent` | Ignores accents, so `é` equals `e`. |
| `nfc` | Compares text in [Unicode normalization form](https://www.unicode.org/reports/tr15/) NFC, so an accented letter equals the same letter written with a combining accent. |
| `icu_noaccent` | Ignores accents and sorts in alphabetical order. |
| `de`, `fr`, `sv` and the other language codes | Compare and sort by the rules of a language or region. See [Language collations](#language-collations). |
| `unicode` | Compares and sorts by the root rules of Unicode, which belong to no language. |
| `C`, `POSIX`, `ucs_basic`, `pg_c_utf8`, `pg_unicode_fast`, `"binary"` | Compare bytes, whatever the default collation. |
| `"default"` | Takes away the collation of a value. See [Mixed collations](#mixed-collations). |

`pg_collation` lists these collations, except `"binary"`:

<SqlLogicTest id="reference/sql/expressions/collations/list_builtin" />

This example compares three pairs of strings with `nocase`, `noaccent` and both:

<SqlLogicTest id="reference/sql/expressions/collations/compare" />

`nfc` makes two ways of writing the same accented letter equal. Here `'cafe' || chr(769)` writes `é` as `e` followed by the combining accent U+0301:

<SqlLogicTest id="reference/sql/expressions/collations/nfc" />

`icu_noaccent` ignores accents but tells uppercase and lowercase letters apart. It sorts letters alphabetically, so `apple` comes before `Banana`:

<SqlLogicTest id="reference/sql/expressions/collations/icu_noaccent" />

<a id="locale-collations"></a>

## Language collations

A language collation compares and sorts text by the rules of a language. The rules are those of the [Unicode Collation Algorithm](https://www.unicode.org/reports/tr10/), with the changes for each language from the [CLDR](https://cldr.unicode.org/) locale data: the rules [ICU](https://icu.unicode.org/) implements. SereneDB carries these rules and their data itself, so the order doesn't depend on an ICU library installed on the machine. The name of a language collation is a language code, such as `de` for German, or a language and a region, such as `de_at` for German in Austria. German sorts `Ä` with `A`:

<SqlLogicTest id="reference/sql/expressions/collations/order" />

Each language can sort the same strings in its own order. Swedish puts `Ä` after `Z`, and Lithuanian puts `y` between `i` and `j`. Without a collation, the bytes decide: uppercase letters come before lowercase ones, and `Ä` comes last.

<SqlLogicTest id="reference/sql/expressions/collations/order_languages" />

Language collations tell uppercase and lowercase letters apart. Combine one with `nocase` to ignore case:

<SqlLogicTest id="reference/sql/expressions/collations/locale_case" />

To find the collation of a language, query `pg_collation`:

<SqlLogicTest id="reference/sql/expressions/collations/list" />

## Collation names

Collation names ignore letter case, with or without quotes. A name can be qualified with the schema `pg_catalog`:

<SqlLogicTest id="reference/sql/expressions/collations/names" />

An unknown name fails, and the error suggests the closest one:

<SqlLogicTest id="reference/sql/expressions/collations/unknown" />

## Combine collations

Join collation names with dots to apply several at once. `nocase` and `noaccent` combine with any collation, in any order:

<SqlLogicTest id="reference/sql/expressions/collations/combine" />

A combination holds at most one of `nfc`, `icu_noaccent` and the language collations. A second one fails:

<SqlLogicTest id="reference/sql/expressions/collations/combine_error" />

## Column collations

A column gets a collation in `CREATE TABLE`. Comparisons and sorts of the column use it with no `COLLATE` in the query. Here the email address matches in any letter case:

<SqlLogicTest id="reference/sql/expressions/collations/column" />

The result of a function or a cast keeps the collation of its text, so `left(email, 1)` and `email::text` match in any letter case too. A [domain](../statements/create-domain.md) with a `COLLATE` gives its collation to every column of its type:

<SqlLogicTest id="reference/sql/expressions/collations/domain" />

A `PRIMARY KEY` or `UNIQUE` column with a collation rejects a value that the collation finds equal to a stored one. This `INSERT` fails with `duplicate key value violates unique constraint "users_pkey"`:

<SqlLogicTest id="reference/sql/expressions/collations/column_duplicate" hideResult />

The `collation_name` column of `information_schema.columns` shows the collation of each column, and so does psql's `\d`. In `pg_attribute`, `attcollation` holds the oid of the column's collation in `pg_collation`, which is `default` for a column declared without one. A combination such as `nocase.noaccent` has no row in `pg_collation`, so the catalogs show no collation for its column:

<SqlLogicTest id="reference/sql/expressions/collations/catalog" />

`ALTER TABLE` gives a collation to a column it changes or adds:

<SqlLogicTest id="reference/sql/expressions/collations/alter" />

## Mixed collations

A comparison of two values with different collations fails. This table's column has the collation `noaccent`:

<SqlLogicTest id="reference/sql/expressions/collations/cities" />

A `COLLATE` on the other side of the comparison doesn't replace the column's collation, so this query fails:

<SqlLogicTest id="reference/sql/expressions/collations/mixed_error" />

Write the `COLLATE` on the column to replace its collation:

<SqlLogicTest id="reference/sql/expressions/collations/mixed_fix" />

A join on two columns with different collations fails too. Write the same `COLLATE` on both columns:

<SqlLogicTest id="reference/sql/expressions/collations/mixed_join" />

`COLLATE "C"` compares the bytes of the column. `COLLATE "default"` takes away the column's collation, so the comparison uses the collation of the other side:

<SqlLogicTest id="reference/sql/expressions/collations/bytes" />

<a id="default-collations"></a>

## Default collation

The `default_collation` setting gives a collation to every text value that has none of its own, including the columns declared without one. A plain `SET` changes it for every session on the server:

<SqlLogicTest id="reference/sql/expressions/collations/default" />

The server-wide value lasts until `RESET` or a server restart:

<SqlLogicTest id="reference/sql/expressions/collations/default_reset" />

Only a superuser can change the server-wide value. Other users get an error:

<SqlLogicTest id="reference/sql/expressions/collations/default_superuser" />

`SET SESSION` changes the default collation of the current session only, and any user can run it:

<SqlLogicTest id="reference/sql/expressions/collations/default_session" />

[SET and RESET](../statements/set.md) describes the scopes of a setting.

## Where collations apply

A collation decides which values are equal and how they sort in:

- comparison operators, `BETWEEN` and `IN`
- `ORDER BY`, `GROUP BY` and `SELECT DISTINCT`
- `UNION`, `INTERSECT` and `EXCEPT`
- join conditions and `PARTITION BY`
- `min`, `max`, `greatest` and `least`

Values that the collation finds equal form one group. Here `SQL` and `sql` are one tag:

<SqlLogicTest id="reference/sql/expressions/collations/group" />

## LIKE and ILIKE

`LIKE`, `ILIKE` and their `NOT` forms follow `nocase` and `noaccent`:

<SqlLogicTest id="reference/sql/expressions/collations/like" />

## Collations of other types

Only text values take a collation. `COLLATE` on any other type fails:

<SqlLogicTest id="reference/sql/expressions/collations/non_text" />
