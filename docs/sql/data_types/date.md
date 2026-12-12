---
title: Date
description: "The DATE type stores a calendar day. Write dates as YYYY-MM-DD, mark dates before the common era with BC, and use the special values epoch and infinity."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

| Name   | Aliases | Description                      |
| :----- | :------ | :------------------------------- |
| `DATE` |         | Calendar date (year, month, day) |

A date specifies a combination of year, month and day. SereneDB follows the SQL standard's lead by counting dates exclusively in the Gregorian calendar, even for years before that calendar was in use. Dates can be created using the `DATE` keyword, where the data must be formatted according to the ISO 8601 format (`YYYY-MM-DD`).

A date followed by `BC` or `(BC)` is a date before the common era: `0001-12-31 BC` is the day before `0001-01-01`. `AD` marks the common era and can be left out. A year 0 with `BC` is an error.

<SqlLogicTest id="sql/data_types/date/example_001" />

## Special Values

There are also three special date values that can be used on input:

| Input string | Description                       |
| :----------- | :-------------------------------- |
| epoch        | 1970-01-01 (Unix system day zero) |
| infinity     | Later than all other dates        |
| -infinity    | Earlier than all other dates      |

The values `infinity` and `-infinity` are specially represented inside the system and will be displayed unchanged,
while `epoch` is simply a notational shorthand that will be converted to the date value when read.
Casting these special values to `VARCHAR` shows their textual representation:

<SqlLogicTest id="sql/data_types/date/example_002" />

## Functions

See [Date and time functions](../../reference/sql/functions/date-and-time.md).
