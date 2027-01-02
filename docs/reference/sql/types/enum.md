---
redirect_from:
    - /docs/sql/data_types/enum
title: "ENUM type: define a list of values"
sidebar_label: Enum
description: "Define an ENUM type with CREATE TYPE ... AS ENUM, from a list of values or a query. Compare enums with strings, sort them by definition order, drop them."
split: headings
sidebar_position: 12
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

| Name   | Description                                           |
| :----- | :---------------------------------------------------- |
| `ENUM` | A fixed list of the text values a column can hold     |

An enum type lists every value a column may hold, each value once. A column for the days of the week, for example, can be an enum of the seven day names. An enum suits a text column with few distinct values, that is, with a low cardinality.

In SereneDB, an enum column takes about as much disk space as a text column with the same values, and it doesn't make queries faster: grouping by an enum column takes longer than grouping by the same values stored as text. What an enum adds is a fixed list of allowed values, which sort in the order of the list.

## Creating Enums

Create an enum from a list of values:

<SqlLogicTest id="reference/sql/types/enum/example_001" />

An enum can be created in a given schema:

<SqlLogicTest id="reference/sql/types/enum/example_002" />

A [cast](../expressions/casting.md) can create an anonymous enum on the spot:

<SqlLogicTest id="reference/sql/types/enum/example_003" />

`CREATE TYPE ... AS ENUM` also takes a `SELECT` that returns one column of `VARCHAR` values. Repeated values give a single label, and `NULL`s are left out:

<SqlLogicTest id="reference/sql/types/enum/example_004" />

When you import data from a file, you can create the enum from a `VARCHAR` column of the file first, and then load the data:

<SqlLogicTest id="reference/sql/types/enum/example_005" />

## Using Enums

Enum values are case-sensitive: 'maltese' and 'Maltese' are two different values.

<SqlLogicTest id="reference/sql/types/enum/example_006" />

Once created, an enum can be used wherever a built-in type can. Here a table has a column of the enum type:

<SqlLogicTest id="reference/sql/types/enum/example_007" />

Inserting a value that the enum `mood` doesn't have, such as `quackity-quack`, fails:

<SqlLogicTest id="reference/sql/types/enum/example_008" />

## Enums vs. Strings

Where a function expects text, an enum value converts to `VARCHAR`, so the text functions accept enums:

<SqlLogicTest id="reference/sql/types/enum/example_009" />

Values of two different enum types are equal when they have the same label:

<SqlLogicTest id="reference/sql/types/enum/example_010" />

Wherever else values of two enum types meet, in a comparison with `<` or `>`, a `CASE`, a `COALESCE`, a list or a `UNION`, they become `TEXT` too, so they sort by their letters and not in the order of either type. In a `CASE`, a `COALESCE`, a list or a `UNION`, an enum also becomes `TEXT` beside a text column, while a string constant beside it converts to the enum type. Beside a number or a date it becomes `TEXT` in a `UNION`, and the others fail with an error that asks for a cast:

<SqlLogicTest id="reference/sql/types/enum/beside_text" />

When an enum is compared with text, the text converts to the enum type. A text that isn't one of its values becomes `NULL`, so the comparison is `NULL` and matches no row, with `<>` as well. `BETWEEN` and `IN` with a list of values do the same. `IS DISTINCT FROM`, `IS NOT DISTINCT FROM` and `IN` with a subquery compare the two as text instead, so such a text is distinct from every row, also from a `NULL`. Here no name is a mood:

<SqlLogicTest id="reference/sql/types/enum/example_011" />

A constant that is one of the values finds its rows:

<SqlLogicTest id="reference/sql/types/enum/example_012" />

<DocCallout type="attention" title="Warning">

A misspelled value matches no row, and raises no error:

</DocCallout>

<SqlLogicTest id="reference/sql/types/enum/example_013" />

For an error on a value that isn't in the enum, cast the value to the enum type:

<SqlLogicTest id="reference/sql/types/enum/example_014" />

## Ordering of Enums

Enum values sort in the order the definition of the enum lists them. For example:

<SqlLogicTest id="reference/sql/types/enum/example_015" />

<SqlLogicTest id="reference/sql/types/enum/example_016" />

A comparison with text follows that order too, since the text converts to the enum type:

<SqlLogicTest id="reference/sql/types/enum/example_017" />

Casting the text to the enum type returns the same rows, and fails for a value that isn't in the enum:

<SqlLogicTest id="reference/sql/types/enum/example_018" />

## Functions

See [Enum Functions](../functions/enum.md).

For example, `enum_range` lists the values of the `mood` enum:

<SqlLogicTest id="reference/sql/types/enum/example_019" />

## Changing Values

`ALTER TYPE ... ADD VALUE` adds a value after the last one, or `BEFORE` or `AFTER` another one:

<SqlLogicTest id="reference/sql/types/enum/add_value" />

`ALTER TYPE ... RENAME VALUE` gives a value another name:

<SqlLogicTest id="reference/sql/types/enum/rename_value" />

A value at the end changes only the catalog, however many rows the tables have. A value before or after another one rewrites the columns of the type in every table, as [`ALTER TABLE ... ALTER COLUMN ... TYPE`](../statements/alter-table.md) does, because a row stores the position of its value. So does the value that takes a type past 255 or past 65,535 values, where the position needs more bytes.

A new name shows in every row, and the defaults, constraints, views and functions that name the value follow it. The body of a function written as a string keeps its text. If a stored generated column or an index holds the text of the values, such as `(mood::TEXT)`, `RENAME VALUE` fails, since the old name would stay there.

A temporary table of another session shows the new names and takes the values added at the end, like any table. If a value comes before or after another one, that table keeps the values it was created with: its rows stay as they are, and a value it doesn't know is refused.

A value can't be removed from a type.

## Enum Removal

Enum types are stored in the catalog, and `DROP TYPE` removes one:

<SqlLogicTest id="reference/sql/types/enum/example_020" hideResult />

`DROP TYPE` fails while a column, a function, a view or another type uses the type: `cannot drop type ⟨name⟩ because other objects depend on it`. `DROP TYPE ... CASCADE` drops them together with the type.
