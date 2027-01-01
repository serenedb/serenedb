---
redirect_from:
    - /docs/sql/functions/dateformat
title: "SQL date formats: to_char, to_date, strftime"
sidebar_label: Date Format Functions
description: "Format a timestamp or date as text with to_char or strftime, and read text in any format with to_date, to_timestamp or strptime. Lists all patterns."
split: headings
sidebar_position: 7
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

To format a timestamp or a date as text in SQL, use `to_char`. To read text in a given format, use `to_timestamp` or `to_date`:

<SqlLogicTest id="reference/sql/functions/date-formatting/overview" />

The second argument is a template, as in PostgreSQL: `DD` stands for the day, `MM` for the month and `YYYY` for the year. [Template patterns](#template-patterns) lists them all.

`strftime` and `strptime` do the same with codes that start with `%`, as in C and Python. [Format specifiers](#format-specifiers) lists these codes:

<SqlLogicTest id="reference/sql/functions/date-formatting/percent_overview" />

## Common timestamp formats

| Result | Template for `to_char` | Format for `strftime` |
| --- | --- | --- |
| `2024-03-05 14:07:09` | `'YYYY-MM-DD HH24:MI:SS'` | `'%Y-%m-%d %H:%M:%S'` |
| `2024-03-05T14:07:09.123` | `'YYYY-MM-DD"T"HH24:MI:SS.MS'` | `'%Y-%m-%dT%H:%M:%S.%g'` |
| `20240305` | `'YYYYMMDD'` | `'%Y%m%d'` |
| `2024-03` | `'YYYY-MM'` | `'%Y-%m'` |
| `03/05/2024` | `'MM/DD/YYYY'` | `'%m/%d/%Y'` |
| `05.03.2024 14:07` | `'DD.MM.YYYY HH24:MI'` | `'%d.%m.%Y %H:%M'` |
| `5 Mar 2024` | `'FMDD Mon YYYY'` | `'%-d %b %Y'` |
| `Tuesday, March 5, 2024` | `'FMDay, FMMonth FMDD, YYYY'` | `'%A, %B %-d, %Y'` |
| `02:07 PM` | `'HH12:MI AM'` | `'%I:%M %p'` |

## Functions that format and read dates

| Function | Converts | Format |
| --- | --- | --- |
| [`to_char`](#postgresql-formatting-functions) | A date, a timestamp, a time or an interval to text | `'YYYY-MM-DD'` |
| [`to_date`](#to_datetext-format) | Text to a `DATE` | `'YYYY-MM-DD'` |
| [`to_timestamp`](#to_timestamptext-format) | Text to a `TIMESTAMPTZ` | `'YYYY-MM-DD'` |
| [`strftime`](#strftime-examples) | A date or a timestamp to text | `'%Y-%m-%d'` |
| [`strptime`](#strptime-examples) | Text to a `TIMESTAMP` | `'%Y-%m-%d'` |
| [`try_strptime`](#get-null-for-text-that-doesnt-match) | Text to a `TIMESTAMP`, or to `NULL` when it doesn't match | `'%Y-%m-%d'` |

PostgreSQL has `to_char`, `to_date` and `to_timestamp` too. It has no `strftime` or `strptime`.

## Default date and timestamp format

Without a format, dates and timestamps are written in ISO format, with the year first:

<SqlLogicTest id="reference/sql/functions/date-formatting/default_format" />

The `DateStyle` [setting](../../settings.md#session-and-postgresql-compatibility) doesn't change this format.

Text in ISO format needs no function. A [cast](../expressions/casting.md) such as `'2024-03-05 14:07:09'::TIMESTAMP` reads it. For text in any other format, a cast is an error:

<SqlLogicTest id="reference/sql/functions/date-formatting/cast_error" />

`to_date('05/03/2024', 'DD/MM/YYYY')` reads this text as March 5, 2024.

## Format a timestamp or date with to_char {#postgresql-formatting-functions}

Some examples below use this table:

<SqlLogicTest id="reference/sql/functions/date-formatting/orders" />

`to_char(value, template)` writes a part of the value in place of each pattern in the template. All other characters are copied:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_char_orders" />

The result is text. It can also group rows, here by month:

<SqlLogicTest id="reference/sql/functions/date-formatting/by_month" />

For numbers, see [`to_char(x, format)`](./numeric.md#to_charx-format) and [`to_number(text, format)`](./numeric.md#to_numbertext-format).

### to_char(timestamp, format)

Formats a `TIMESTAMP` or a `DATE`. A `DATE` has the time `00:00:00`. The result is `NULL` for an empty template, for a `NULL` argument and for `infinity`.

The value needs a type. `to_char('2024-03-05', 'YYYY')` fails with `Could not choose a best candidate function`, and `to_char(DATE '2024-03-05', 'YYYY')` works.

### to_char(timestamptz, format)

Formats a `TIMESTAMPTZ` in the [session time zone](./date-and-time.md#set-the-session-time-zone). To format it in another zone, convert it with [`AT TIME ZONE`](./date-and-time.md#at-time-zone) first:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_char_timestamptz" />

### to_char(interval, format)

Formats an `INTERVAL`. `HH24` writes all the hours, which can be more than 24. `YYYY`, `MM` and `DD` write the years, months and days of the interval. A `TIME` is formatted as the time since midnight:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_char_interval" />

An interval has no calendar date, so patterns that need one, such as `Day`, `Month`, `D` and `TZ`, are an error:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_char_interval_error" />

## Read text as a date or timestamp with to_date and to_timestamp

These functions read text that a cast can't read, such as `05/03/2024`. The template tells them what each part of the text means.

### to_date(text, format)

Reads a date from text and returns a `DATE`:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_date" />

A value out of range is an error. Here the template reads `13` as the month:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_date_out_of_range" />

Text that doesn't fit the template is an error too:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_date_mismatch" />

To get `NULL` in place of an error, use [`try_strptime`](#get-null-for-text-that-doesnt-match).

### to_timestamp(text, format)

Reads a timestamp from text and returns a `TIMESTAMPTZ`. Text without a time zone is read in the [session time zone](./date-and-time.md#set-the-session-time-zone). Cast the result to `TIMESTAMP` if you don't need a zone:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_timestamp" />

`HH` and `HH12` read the hours of a 12-hour clock. For hours from 00 to 23, use `HH24`:

<SqlLogicTest id="reference/sql/functions/date-formatting/to_timestamp_hour_error" />

To convert a Unix time such as `1709647629`, use [`to_timestamp(seconds)`](./date-and-time.md#to_timestampdouble).

### Rules for reading text with a template

- Letter case doesn't matter: `march` fits `Month`.
- Extra spaces are skipped. A separator in the template, such as `/`, fits any other separator.
- With `FX` at the start of the template, each separator in the template stands for exactly one character of the text.
- Text after the end of the template is ignored.
- A month or a day that is missing becomes `01`, and a missing time `00:00:00`. Without a year, the result is in the year 1 BC.
- `YY` takes the year closest to 2020: `70` is 1970, and `69` is 2069.
- The names of weekdays and the quarter `Q` are read and ignored.
- ISO week patterns, such as `IYYY` and `IW`, can't be combined with a month or a day of the month.
- An empty string gives a date in the year 1 BC. Use `nullif(text, '')` to get `NULL`.

<SqlLogicTest id="reference/sql/functions/date-formatting/reading_rules" />

## Template patterns

`to_char`, `to_date` and `to_timestamp` use the same patterns. The examples are for `2024-03-05 14:07:09.123456`, a Tuesday. All patterns also work in lower case, such as `yyyy`. For names, the letter case of the pattern decides the letter case of the result.

| Date pattern | Meaning | Example |
| --- | --- | --- |
| `YYYY` | Year, with four or more digits | `2024` |
| `Y,YYY` | Year with a comma | `2,024` |
| `YYY`, `YY`, `Y` | Last three, two or one digits of the year | `024`, `24`, `4` |
| `BC`, `AD`, `bc`, `ad` | Era | `AD`, `ad` |
| `B.C.`, `A.D.`, `b.c.`, `a.d.` | Era with periods | `A.D.`, `a.d.` |
| `CC` | Century. The 21st century starts in 2001. | `21` |
| `Q` | Quarter, 1 to 4 | `1` |
| `MM` | Month, 01 to 12 | `03` |
| `MONTH`, `Month`, `month` | Month name, followed by spaces up to 9 characters | `MARCH`, `March`, `march` |
| `MON`, `Mon`, `mon` | Month name with 3 letters | `MAR`, `Mar`, `mar` |
| `RM`, `rm` | Month in Roman numerals, followed by spaces up to 4 characters | `III`, `iii` |
| `DD` | Day of the month, 01 to 31 | `05` |
| `DDD` | Day of the year, 001 to 366 | `065` |
| `DAY`, `Day`, `day` | Weekday name, followed by spaces up to 9 characters | `TUESDAY`, `Tuesday`, `tuesday` |
| `DY`, `Dy`, `dy` | Weekday name with 3 letters | `TUE`, `Tue`, `tue` |
| `D` | Weekday from 1 for Sunday to 7 for Saturday | `3` |
| `W` | Week of the month, 1 to 5. Week 1 has the days 1 to 7. | `1` |
| `WW` | Week of the year, 01 to 53. Week 1 starts on January 1. | `10` |
| `IYYY`, `IYY`, `IY`, `I` | Year of the ISO week, or its last three, two or one digits | `2024`, `024`, `24`, `4` |
| `IW` | ISO week, 01 to 53 | `10` |
| `ID` | ISO weekday from 1 for Monday to 7 for Sunday | `2` |
| `IDDD` | Day of the ISO year, 001 to 371 | `065` |
| `J` | Days since November 24, 4714 BC (Julian day), counted from local midnight | `2460375` |

| Time pattern | Meaning | Example |
| --- | --- | --- |
| `HH24` | Hour, 00 to 23 | `14` |
| `HH12`, `HH` | Hour, 01 to 12 | `02` |
| `AM`, `PM`, `am`, `pm` | Half of the day | `PM`, `pm` |
| `A.M.`, `P.M.`, `a.m.`, `p.m.` | Half of the day, with periods | `P.M.`, `p.m.` |
| `MI` | Minute, 00 to 59 | `07` |
| `SS` | Second, 00 to 59 | `09` |
| `MS` | Millisecond, 000 to 999 | `123` |
| `US` | Microsecond, 000000 to 999999 | `123456` |
| `FF1` to `FF6` | Fraction of the second with 1 to 6 digits | `1` to `123456` |
| `SSSS`, `SSSSS` | Seconds since midnight, 0 to 86399 | `50829` |

### Time zone patterns

These patterns write the offset of the session time zone from UTC. For a `TIMESTAMP`, which has no zone, `TZ` writes nothing and the others write a zero offset. `to_timestamp` reads them:

| Pattern | Written by `to_char` | Read by `to_timestamp` |
| --- | --- | --- |
| `OF` | `+00` or `+05:30` | `+05` or `+05:30` |
| `TZH` | Hours with a sign, such as `+05` | The same |
| `TZM` | Minutes, such as `30` | The same |
| `TZ`, `tz` | `UTC` or `GMT` when the session time zone is one of these, and an offset such as `+0530` in other zones | An abbreviation such as `EST`, `CEST` or `UTC` in any letter case, or an offset such as `+05:30` |

`TZ` reads the same [abbreviations](../types/date-and-time.md#abbreviations) as a cast from text, each with its own offset: `CET` is an hour ahead of UTC in July too. In PostgreSQL, `TZ` also writes the abbreviation of the zone, such as `IST` or `CET`.

### Text in a template

Characters such as `-` and `:` are copied. Put letters in double quotes, because many of them are patterns. Without quotes, `DDTH` means the day with the ending `TH`:

<SqlLogicTest id="reference/sql/functions/date-formatting/literal_text" />

For a double quote in the result, write `\"`.

### Padding and ordinal numbers {#template-pattern-modifiers}

Names and numbers have a fixed width by default. `FM` before a pattern removes the spaces and leading zeros, and `th` after it adds an ending such as `st` or `th`:

<SqlLogicTest id="reference/sql/functions/date-formatting/modifiers" />

| Modifier | Effect | Example |
| --- | --- | --- |
| `FM` before a pattern | No padding spaces and no leading zeros | `FMMonth` writes `March` |
| `TH` after a pattern | Ordinal ending in upper case | `DDTH` writes `05TH` |
| `th` after a pattern | Ordinal ending in lower case | `DDth` writes `05th` |
| `TM` before a name pattern | No padding spaces. The names stay in English. | `TMMonth` writes `March` |
| `FX` at the start of a template | Each separator stands for exactly one character when text is read | `FXDD Month YYYY` |

## Format and read dates with strftime and strptime

These functions use [format specifiers](#format-specifiers). [Format and parse](./date-and-time.md#format-and-parse) describes their arguments.

### Format a timestamp with strftime {#strftime-examples}

[`strftime`](./date-and-time.md#strftimetimestamp-format) writes a date or a timestamp as text:

<SqlLogicTest id="reference/sql/functions/date-formatting/strftime" />

The format must be a constant that isn't empty. For a `TIME` or an `INTERVAL`, use [`to_char`](#to_charinterval-format).

### Read a timestamp with strptime {#strptime-examples}

[`strptime`](./date-and-time.md#strptimetext-format) returns a `TIMESTAMP`. With `%z` or `%Z` in the format, it returns a `TIMESTAMPTZ`:

<SqlLogicTest id="reference/sql/functions/date-formatting/strptime" />

Text that doesn't match is an error that shows where the problem is:

<SqlLogicTest id="reference/sql/functions/date-formatting/strptime_error" />

`strptime` reads text by these rules:

- The whole text must match. A space in the format matches one or more spaces, and spaces at the start and the end are skipped.
- Numbers can be with or without leading zeros: `%d` reads `05` and `5`.
- Names can be in any letter case. A weekday isn't compared with the date.
- A month or a day that is missing becomes `01`, and a missing time `00:00:00`. Without a year, the result is in 1900.

### Get NULL for text that doesn't match

[`try_strptime`](./date-and-time.md#try_strptimetext-format) returns `NULL` for text that doesn't match. Both `strptime` and `try_strptime` also take a list of formats and use the first one that matches:

<SqlLogicTest id="reference/sql/functions/date-formatting/try_strptime" />

### Format specifiers

The examples are for `2024-03-05 14:07:09.123456`, a Tuesday. A `-` after the `%` writes a number without leading zeros.

| Specifier | Meaning | Example |
| --- | --- | --- |
| `%Y` | Year | `2024` |
| `%y`, `%-y` | Year without the century. When text is read, `00` to `68` are 2000 to 2068, and `69` to `99` are 1969 to 1999. | `24` |
| `%m`, `%-m` | Month, 01 to 12 | `03`, `3` |
| `%B` | Month name | `March` |
| `%b`, `%h` | Short month name | `Mar` |
| `%d`, `%-d` | Day of the month, 01 to 31 | `05`, `5` |
| `%j`, `%-j` | Day of the year, 001 to 366 | `065`, `65` |
| `%A` | Weekday name | `Tuesday` |
| `%a` | Short weekday name | `Tue` |
| `%u` | ISO weekday from 1 for Monday to 7 for Sunday | `2` |
| `%w` | Weekday from 0 for Sunday to 6 for Saturday | `2` |
| `%H`, `%-H` | Hour, 00 to 23 | `14` |
| `%I`, `%-I` | Hour, 01 to 12 | `02`, `2` |
| `%p` | `AM` or `PM` | `PM` |
| `%M`, `%-M` | Minute, 00 to 59 | `07`, `7` |
| `%S`, `%-S` | Second, 00 to 59 | `09`, `9` |
| `%g` | Millisecond, with 3 digits | `123` |
| `%f` | Microsecond, with 6 digits | `123456` |
| `%n` | Nanosecond, with 9 digits | `123456000` |
| `%z` | [Offset from UTC](https://en.wikipedia.org/wiki/ISO_8601#Time_offsets_from_UTC): `+05`, `+0530` or `+05:30` | `+00` |
| `%Z` | Time zone name, empty for a `TIMESTAMP`. When text is read, also an abbreviation such as `PST`. | `Europe/Berlin` |
| `%G` | Year of the ISO week `%V` | `2024` |
| `%V` | ISO week, 01 to 53, starting on Monday. Week 01 contains January 4. | `10` |
| `%U` | Week, 00 to 53. Week 01 starts on the first Sunday of the year. | `09` |
| `%W` | Week, 00 to 53. Week 01 starts on the first Monday of the year. | `10` |
| `%x` | Date, same as `%Y-%m-%d` | `2024-03-05` |
| `%X`, `%T` | Time, same as `%H:%M:%S` | `14:07:09` |
| `%c` | Date and time, same as `%x %X` | `2024-03-05 14:07:09` |
| `%%` | A percent sign | `%` |

Any other specifier is an error, such as `Unrecognized format for strftime/strptime: %k`.

## ISO week numbers

The days around New Year can belong to a week of the other year. Write the ISO week `%V` with the ISO year `%G`, and `IW` with `IYYY`. With the calendar year, December 30, 2024 ends up in the first week of 2024:

<SqlLogicTest id="reference/sql/functions/date-formatting/week_numbers" />

`%U` and `%W` count the weeks of the calendar year. The days before week 01 are in week 00.

## Common mistakes in date formats

Templates and `%` specifiers belong to different functions. The wrong kind isn't an error, and neither is `MM` for minutes:

<SqlLogicTest id="reference/sql/functions/date-formatting/mixed_up_formats" />

- `to_char` copies the `%` and reads single letters such as `Y` and `d` as patterns.
- `strftime` copies a template as it is.
- `MM` is the month in a template. Minutes are `MI`.

<a id="csv-parsing"></a>

## Date formats in CSV and JSON files

`read_csv` has two options for dates in another format, `dateformat` and `timestampformat`. Both take `%` specifiers. This file has timestamps with the day first:

<SqlLogicTest id="reference/sql/functions/date-formatting/csv_write" />

<SqlLogicTest id="reference/sql/functions/date-formatting/csv_read" />

`COPY ... FROM` loads such a file into a table:

<SqlLogicTest id="reference/sql/functions/date-formatting/csv_load" />

Without these options, the CSV reader [detects common formats](../../../data/formats/csv-detection-and-errors.md#dates-and-timestamps). [`COPY`](../statements/copy.md) lists the options for writing files. [JSON files](../../../data/formats/json.md#set-the-columns-yourself) take the same two options.
