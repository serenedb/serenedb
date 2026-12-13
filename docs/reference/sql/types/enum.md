---
redirect_from:
    - /docs/sql/data_types/enum
title: Enum
description: "Define an ENUM type with CREATE TYPE ... AS ENUM, from a list of values or a query. Compare enums with strings, sort them by definition order and drop them."
split: headings
sidebar_position: 12
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

| Name   | Description                                                    |
| :----- | :------------------------------------------------------------- |
| `ENUM` | Dictionary representing all possible string values of a column |

The enum type represents a dictionary data structure with all possible unique values of a column. For example, a column storing the days of the week can be an enum holding all possible days. Enums are particularly interesting for string columns with low cardinality (i.e., fewer distinct values). This is because the column only stores a numerical reference to the string in the enum dictionary, resulting in immense savings in disk storage and faster query performance.

## Creating Enums

You can create an enum using hardcoded values:

<SqlLogicTest id="reference/sql/types/enum/example_001" />

You can create enums in a specific schema:

<SqlLogicTest id="reference/sql/types/enum/example_002" />

Anonymous enums can be created on the fly during [casting](../expressions/casting.md):

<SqlLogicTest id="reference/sql/types/enum/example_003" />

You can also create an enum using a `SELECT` statement that returns a single column of `VARCHAR`s.
The set of values from the select statement will be deduplicated automatically,
and `NULL` values will be ignored:

<SqlLogicTest id="reference/sql/types/enum/example_004" />

If you are importing data from a file, you can create an enum for a `VARCHAR` column before importing:

<SqlLogicTest id="reference/sql/types/enum/example_005" />

## Using Enums

Enum values are case-sensitive, so 'maltese' and 'Maltese' are considered different values:

<SqlLogicTest id="reference/sql/types/enum/example_006" />

After an enum has been created, it can be used anywhere a standard built-in type is used.
For example, we can create a table with a column that references the enum.

<SqlLogicTest id="reference/sql/types/enum/example_007" />

The following query will fail since the mood type does not have a `quackity-quack` value.

<SqlLogicTest id="reference/sql/types/enum/example_008" />

## Enums vs. Strings

An enum value converts to `VARCHAR` wherever a function needs text, so text functions take enums:

<SqlLogicTest id="reference/sql/types/enum/example_009" />

Values of two different enum types are equal when their labels are:

<SqlLogicTest id="reference/sql/types/enum/example_010" />

To order values of two different enum types, cast both to `TEXT`.

When you compare an enum with text, the text is converted to the enum type. Text that isn't one of the values converts to `NULL`, so the comparison is `NULL` and finds no rows, also with `<>`. Here no name is a mood:

<SqlLogicTest id="reference/sql/types/enum/example_011" />

A constant that is one of the values finds its rows:

<SqlLogicTest id="reference/sql/types/enum/example_012" />

<DocCallout type="attention" title="Warning">

A misspelled value finds no rows and raises no error:

</DocCallout>

<SqlLogicTest id="reference/sql/types/enum/example_013" />

To get an error for a value that isn't in the enum, cast it to the enum type:

<SqlLogicTest id="reference/sql/types/enum/example_014" />

## Ordering of Enums

Enum values are ordered according to their order in the enum's definition. For example:

<SqlLogicTest id="reference/sql/types/enum/example_015" />

<SqlLogicTest id="reference/sql/types/enum/example_016" />

A comparison with text follows the enum's order too, because the text is converted to the enum type:

<SqlLogicTest id="reference/sql/types/enum/example_017" />

Casting the text to the enum type gives the same rows, and an error for a value that isn't in the enum:

<SqlLogicTest id="reference/sql/types/enum/example_018" />

## Functions

See [Enum Functions](../functions/enum.md).

For example, show the available values in the `mood` enum using the `enum_range` function:

<SqlLogicTest id="reference/sql/types/enum/example_019" />

## Enum Removal

Enum types are stored in the catalog. `DROP TYPE` removes one:

<SqlLogicTest id="reference/sql/types/enum/example_020" hideResult />

`DROP TYPE` fails while a column declared with the type in `CREATE TABLE` uses it: `cannot drop type ⟨name⟩ because other objects depend on it`. `DROP TYPE ... CASCADE` drops such columns with the type. A column that got the type from `ALTER TABLE` or `CREATE TABLE ... AS` doesn't stop `DROP TYPE`.

`ALTER TYPE ... ADD VALUE` and `ALTER TYPE ... RENAME VALUE` are not supported. To add a value, create a type with all the values, then change the column to it with [`ALTER TABLE ... ALTER COLUMN ... TYPE`](../statements/alter-table.md).
