---
redirect_from:
    - /docs/sql/data_types/date
    - /docs/sql/data_types/interval
    - /docs/sql/data_types/time
    - /docs/sql/data_types/timestamp
    - /docs/sql/data_types/timezones
    - /docs/preview/sql/data_types/timestamp
    - /docs/stable/sql/data_types/timestamp
title: "Date, time, timestamp and interval types"
sidebar_label: Date and time types
description: "Store days, times of day, timestamps and intervals, write them as text, set the session time zone and do arithmetic with dates and intervals."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

| Type | Other names | Holds |
| :--- | :--- | :--- |
| `DATE` | | A calendar day: year, month and day |
| `TIME` | `TIME WITHOUT TIME ZONE` | A time of day |
| `TIMETZ` | `TIME WITH TIME ZONE` | A time of day with a UTC offset |
| `TIME_NS` | `TIME(7)` to `TIME(9)` | A time of day in nanoseconds |
| `TIMESTAMP` | `TIMESTAMP WITHOUT TIME ZONE`, `DATETIME` | A date and a time of day |
| `TIMESTAMPTZ` | `TIMESTAMP WITH TIME ZONE` | A moment, shown in the session time zone |
| `INTERVAL` | | A length of time |

[Timestamp types and their precision](#timestamp-types) lists the timestamp types with other precisions.

## Dates {#dates}

A `DATE` is a day given by its year, month and day. All dates use the Gregorian calendar, also years before it was introduced, as the SQL standard specifies. Write a date with the keyword `DATE` and text in the ISO 8601 form `YYYY-MM-DD`.

A date followed by `BC` or `(BC)` is a date before the common era: `0001-12-31 BC` is the day before `0001-01-01`. `AD` marks the common era and can be left out. A year 0 with `BC` is an error.

<SqlLogicTest id="reference/sql/types/date-and-time/date_example_001" />

## Times of day {#times-of-day}

`TIME` and `TIMETZ` hold the hour, minute, second and microsecond of a day, and `TIME_NS` goes down to nanoseconds. Write a time with the type name as a keyword and text in the ISO 8601 form `hh:mm:ss[.zzzzzz[zzz]][+-TT[:tt]]`.

A time can be followed by `AM` or `PM` to read it on a 12-hour clock: `12:30 AM` is `00:30:00`, `02:30 PM` is `14:30:00`, and an hour past 12 with `AM` or `PM` is an error. A `TIME` ignores a time zone name after the time, with or without a space, such as `12:00:00 UTC` or `12:00:00UTC`, as a `TIMESTAMP` does; the name must be one a `TIMESTAMPTZ` accepts, and any other text after the time and its offset is an error. A `TIMETZ` written with a date, such as `2024-01-02 02:30:00+04`, keeps its time and offset as written. A `TIMETZ` written with a time zone name instead of an offset takes the offset the zone has at the date and time written, or now when no date is written: `10:30 PDT` is `10:30:00-07`, `2024-07-01 10:30 Europe/Berlin` is `10:30:00+02`. A zone name such as `Europe/Berlin` needs the date unless the zone has only ever had one offset, such as `Etc/GMT+5`; an abbreviation such as `PDT` or `MSK` does not. A `TIMETZ` with neither takes the session time zone's offset the same way.

A date in the text of a `TIME` is dropped:

<SqlLogicTest id="reference/sql/types/date-and-time/time_example_001" />

A `TIMETZ` without an offset takes that of the session time zone, here UTC:

<SqlLogicTest id="reference/sql/types/date-and-time/time_example_002" />

Offsets can be negative and can have minutes:

<SqlLogicTest id="reference/sql/types/date-and-time/time_example_003" />

<SqlLogicTest id="reference/sql/types/date-and-time/time_example_004" />

`TIME_NS` keeps nine decimals:

<SqlLogicTest id="reference/sql/types/date-and-time/time_example_005" />

Parquet columns of the type [`TIME` with unit `NANOS`](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#time) are read as `TIME_NS`.

`TIME(p)` with up to six digits and `TIMETZ(p)` ignore the precision `p` and keep microseconds.

<DocCallout type="attention">
A time of day without a date suits only data where the day plays no part. For most data, use a [timestamp type](#timestamps).
</DocCallout>

## Timestamps {#timestamps}

`TIMESTAMP` holds a [date](#dates) and a [time of day](#times-of-day) without a time zone. `TIMESTAMPTZ`, short for `TIMESTAMP WITH TIME ZONE`, holds a moment, and every session sees that moment in its own time zone:

<SqlLogicTest id="reference/sql/types/date-and-time/overview" />

The same order shows `22:30` in Berlin and `16:30` in New York. The pickup time is the same in both sessions.

- Use `TIMESTAMPTZ` for the time when something happened, such as an order or a log entry. A column with `DEFAULT now()` gets the start time of the transaction that inserts the row.
- Use `TIMESTAMP` for a local date and time that is the same for every reader, such as a pickup time in a shop.

### Cast TIMESTAMPTZ to TIMESTAMP {#cast-to-timestamp}

A cast from `TIMESTAMPTZ` to `TIMESTAMP WITHOUT TIME ZONE` gives the date and time of day in the session time zone. `AT TIME ZONE` gives them in the zone that you name:

<SqlLogicTest id="reference/sql/types/date-and-time/cast_to_timestamp" />

The result of the cast depends on the `TimeZone` setting, so the same query can return other values in another session. With `AT TIME ZONE`, the result is the same in every session.

### Cast TIMESTAMP to TIMESTAMPTZ {#cast-to-timestamptz}

In this direction, the value is read as a local time. The cast reads it in the session time zone, and `AT TIME ZONE` in the zone that you name:

<SqlLogicTest id="reference/sql/types/date-and-time/cast_to_timestamptz" />

This is how local times from a file or a device become moments. If the times are text, you can add the zone before the cast: `('2024-07-16 09:00:00' || ' America/New_York')::TIMESTAMPTZ`.

Two more operations convert between the two types, and both use the session time zone:

- an `INSERT` or `UPDATE` that writes one type into a column of the other
- a comparison between a `TIMESTAMP` and a `TIMESTAMPTZ`

[AT TIME ZONE](../functions/date-and-time.md#at-time-zone) also has a function form, `timezone`. On the days when the clocks change, some local times don't exist and others occur twice. [Daylight saving time](../functions/date-and-time.md#daylight-saving-time) describes how they are read.

### Timestamp types and their precision {#timestamp-types}

| Type | Other names | Time zone | Precision |
| --- | --- | --- | --- |
| `TIMESTAMP` | `TIMESTAMP WITHOUT TIME ZONE`, `DATETIME`, `TIMESTAMP_US`, `TIMESTAMP(4)` to `TIMESTAMP(6)` | No | Microseconds |
| `TIMESTAMPTZ` | `TIMESTAMP WITH TIME ZONE` | Yes | Microseconds |
| `TIMESTAMP_S` | `TIMESTAMP(0)` | No | Seconds |
| `TIMESTAMP_MS` | `TIMESTAMP(1)` to `TIMESTAMP(3)` | No | Milliseconds |
| `TIMESTAMP_NS` | `TIMESTAMP(7)` to `TIMESTAMP(9)` | No | Nanoseconds |
| `TIMESTAMPTZ_NS` | | Yes | Nanoseconds |

<SqlLogicTest id="reference/sql/types/date-and-time/precision" />

- The nanosecond types hold values from 1677-09-21 to 2262-04-11. The other types go from the year 290309 BC to 294247.
- Text can have more decimals than the type keeps. `TIMESTAMP_S` and `TIMESTAMP_MS` round them, and the other types cut them off.
- A cast from a more precise type rounds the value.
- `TIMESTAMPTZ(p)` ignores the precision `p` and keeps microseconds.
- `typeof(column)` returns the exact type. `pg_typeof(column)` and `\d` in `psql` show all types without a time zone as `timestamp without time zone`.

#### Nanoseconds in clients {#nanoseconds}

Clients receive the nanosecond types as the wire protocol's `timestamp` and `timestamptz`, which have microseconds. A binary result is cut to microseconds. A text result has all nine digits, and some drivers fail to read it. A cast to `TEXT` gives every client all digits, and a cast to `TIMESTAMP` gives microseconds:

<SqlLogicTest id="reference/sql/types/date-and-time/nanoseconds" />

<a id="conversion-between-strings-and-naïve--time-zone-aware-timestamps"></a>

### Write timestamps as text {#timestamp-text}

Write a timestamp in the form `YYYY-MM-DD hh:mm:ss` of ISO 8601. Decimals and a time zone can follow:

| Part | Example |
| --- | --- |
| Date and time of day | `2024-07-15 14:30:00`, `2024-07-15T14:30` |
| Date alone, which means midnight | `2024-07-15` |
| Decimals of a second | `2024-07-15 14:30:00.25` |
| Offset from UTC | `2024-07-15 14:30:00+02`, `2024-07-15 14:30:00+05:30` |
| `Z` for UTC | `2024-07-15T14:30:00Z` |
| Time zone name | `2024-07-15 14:30:00 Europe/Berlin` |
| Time zone abbreviation | `2024-07-15 14:30:00 CEST` |
| 12-hour clock | `2024-07-15 02:30:00 PM` |
| Era | `0044-03-15 12:00:00 BC`, `2024-07-15 12:00:00 AD` |

A `TIMESTAMPTZ` applies the offset or the zone. Text without one is read as a local time in the session time zone, which is `Europe/Berlin` here:

<SqlLogicTest id="reference/sql/types/date-and-time/zones_in_text" />

A `TIMESTAMP` ignores the offset or the zone and keeps the date and time as written. Cast the text to `TIMESTAMPTZ` to apply them:

<SqlLogicTest id="reference/sql/types/date-and-time/ignored_zones" />

The session time zone also applies to a text constant that you compare with a `TIMESTAMPTZ` column. This query returns the orders of July 16 in Berlin:

<SqlLogicTest id="reference/sql/types/date-and-time/filter_by_day" />

#### Time zone abbreviations {#abbreviations}

Abbreviations such as `CEST` and `PST` are accepted in upper and lower case. The view `pg_timezone_abbrevs` lists them with their offsets.

- Most abbreviations have the same offset all year. `PST` is `-08:00` in July too, when clocks in California show `PDT`, which is `-07:00`. The name `America/Los_Angeles` follows daylight saving time.
- A few, such as `MSK`, stand for a time zone and take its offset at that moment. `2005-07-01 10:30 MSK` has the offset `+04:00`, because Moscow had summer time in that year.
- The session time zone doesn't change their meaning. `IST` is `+02:00`, the time in Israel, also when `TimeZone` is `Asia/Kolkata`.

#### Errors in timestamp text {#text-errors}

Text in another form is an error. Read it with [`strptime`](../functions/date-formatting.md#strptime-examples) and a format:

<SqlLogicTest id="reference/sql/types/date-and-time/text_error" />

| Value | Error |
| --- | --- |
| A day that doesn't exist, such as `2024-02-30 14:30:00` | `timestamp field value out of range: "2024-02-30 14:30:00"` |
| An unknown zone in a cast to `TIMESTAMPTZ` | `Unknown TimeZone 'Berlin'!` |
| An unknown zone in a cast to `TIMESTAMP` | `invalid timestamp field format: ...` |
| `now`, `today` and `yesterday` | `invalid timestamp field format: ...` |
| A number | `Unimplemented type for cast (INTEGER -> TIMESTAMP)` |

For the current time, use `now()` and `current_date`. For a number in Unix time, use [`to_timestamp`](../functions/date-and-time.md#convert-to-and-from-unix-time).

`TRY_CAST` returns `NULL` for text that the type can't read.

## Special values: infinity and epoch {#special-values}

Dates and timestamps accept three special words as text:

| Text | Value |
| --- | --- |
| `infinity` | Later than every other date or timestamp |
| `-infinity` | Earlier than every other date or timestamp |
| `epoch` | 1970-01-01 00:00:00 UTC, the start of Unix time; for a `DATE`, the day 1970-01-01 |

`infinity` and `-infinity` are values of their own and print as these words, also after a cast to `TEXT`. They suit an open end, such as a price that is valid until further notice. `epoch` is another way to write the date and time, and it prints as that date:

<SqlLogicTest id="reference/sql/types/date-and-time/date_example_002" />

<SqlLogicTest id="reference/sql/types/date-and-time/special_values" />

[Infinite values](../functions/date-and-time.md#infinite-values) describes what functions return for them.

<a id="time-zone-support"></a>
<a id="settings"></a>

## Session time zone {#time-zones}

The setting `TimeZone` holds the time zone of the session. It applies when a `TIMESTAMPTZ` is printed, cast or split into days and hours, and when text without an offset is read. Its default is `Etc/UTC`, whatever the time zone of the operating system is.

<SqlLogicTest id="reference/sql/types/date-and-time/set_time_zone" />

`SET TimeZone` takes the name of a time zone, and [Time zone names](#time-zone-names) shows how to list the names. An abbreviation such as `CEST` is an error:

<SqlLogicTest id="reference/sql/types/date-and-time/set_time_zone_error" />

[SET TIME ZONE](../statements/set.md#time-zone) also takes a fixed offset. To set the time zone for more than one session:

- `ALTER ROLE app SET TimeZone = 'Europe/Berlin'` sets it for the sessions of a role.
- `ALTER DATABASE shop SET TimeZone = 'Europe/Berlin'` sets it for the sessions in a database.
- The environment variable `PGTZ` sets it for the sessions that `psql` opens.
- `SET GLOBAL TimeZone = 'Europe/Berlin'`, run by a superuser, changes the default for all sessions until the server restarts.

The server comes with the time zone rules of the [IANA database](https://www.iana.org/time-zones), so it needs no time zone files from the operating system.

### Time zone names {#time-zone-names}

The table function `pg_timezone_names()` lists the time zone names that `SET TimeZone` accepts, with their abbreviations and UTC offsets:

<SqlLogicTest id="reference/sql/types/date-and-time/timezones_example_001" />

### What a TIMESTAMPTZ stores {#instants}

A `TIMESTAMPTZ` stores how much time has passed since 1970-01-01 00:00:00 UTC, in microseconds without leap seconds. It doesn't store a time zone. An offset in the text is applied when the value is read, and the offset in the output is that of the session time zone. So two texts with different offsets can give the same value:

<SqlLogicTest id="reference/sql/types/date-and-time/same_moment" />

To show an order in the time zone of the customer, store the name of that zone in a column of its own and use it with `AT TIME ZONE`.

### Days and hours in a time zone {#temporal-binning}

The day, month and hour of a moment depend on the time zone. In Berlin, the two orders are from different days. In New York, both are from July 15:

<SqlLogicTest id="reference/sql/types/date-and-time/orders_per_day" />

When daylight saving time ends, one hour occurs twice. In Berlin, the clocks went back from 03:00 to 02:00 on October 27, 2024. `EXTRACT` returns `2` for both of these hours, and the offset in the output tells them apart:

<SqlLogicTest id="reference/sql/types/date-and-time/repeated_hour" />

To count rows by hour, group by `date_trunc('hour', moment)` or `time_bucket(INTERVAL '1 hour', moment)`. Both give each of the two hours a group of its own.

## Calendars {#calendar-support}

The setting `Calendar` selects the calendar that `EXTRACT` and `date_trunc` use for a `TIMESTAMPTZ`. Its default is `gregorian`. With `japanese`, the era is the number of the imperial era, and the year is the year in that era:

<SqlLogicTest id="reference/sql/types/date-and-time/calendar" />

The function `icu_calendar_names()` lists the calendars, such as `buddhist`, `hebrew` and `islamic`:

<SqlLogicTest id="reference/sql/types/date-and-time/calendar_names" />

- A `DATE`, a `TIME` and a `TIMESTAMP` are Gregorian under every calendar. So are the results of casting a `TIMESTAMPTZ` to one of them, of `AT TIME ZONE` and of `current_date`.
- If the months of a calendar differ from the Gregorian months, a `TIMESTAMPTZ` also prints in that calendar. With `islamic`, July 15, 2024 is `1446-01-10`.
- `strftime` writes a `TIMESTAMPTZ` with the year, month, day, day of the year and week of the calendar. Months have the English name of the Gregorian month with the same number, as `monthname` gives it, and a 13th month is `Undecimber`.
- In a calendar with 13 months, such as `hebrew`, adding an interval fails with `INTERVALs do not work with 13 month calendars. Try using DATE_DIFF instead.`

If a query returns an unexpected day, hour or year, check the two settings:

<SqlLogicTest id="reference/sql/types/date-and-time/settings" />

## Intervals {#intervals}

An `INTERVAL` is a length of time. Add it to a `DATE`, `TIMESTAMP`, `TIMESTAMPTZ` or `TIME`, or subtract it from one.

An interval keeps three separate counts: months, days and microseconds. Write an amount and a unit, either as a keyword after a number or inside the text. Each unit is turned into the next smaller of the three counts: a year into 12 months, a week into 7 days, an hour into microseconds. An amount that is an expression goes in parentheses. The keyword form takes one unit, so `INTERVAL 1 MONTH 1 DAY` is a syntax error. Text can hold several units, as in `INTERVAL '1 month 1 day'`, a time as `hh:mm:ss` or `hh:mm`, or as `mm:ss.f` with decimals behind the second number, and years and months as `1-2`. An `ago` at the end turns the sign around. The two forms of ISO 8601 work as well, as in `INTERVAL 'P1Y2M3DT4H5M6S'` and `INTERVAL 'P0001-02-03T04:05:06'`:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_001" />

<DocCallout type="attention">
With a unit keyword, an amount with decimals loses them, except with `SECONDS` and `MILLISECONDS`. Put the unit inside the text, as in `INTERVAL '1.5 years'`, or use a smaller unit, as in `INTERVAL 18 MONTHS`:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_002" />
</DocCallout>

The three counts are separate because their lengths vary. A month has 28 to 31 days, and a day in a time zone with daylight saving time has 23 or 25 hours on the days when the clocks change. So adding a month moves a date to the same day of the next month, or to its last day when the month is shorter:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_003" />

### Interval parts {#interval-parts}

`datepart` splits the months into years and months, and the microseconds into hours, minutes and microseconds. The days stay as they are. These six parts add up to the original interval:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_004" />

<DocCallout type="attention">
The part `microsecond` includes the seconds: there is no separate seconds part among the six.
</DocCallout>

Each part comes from one of the three counts:

| Part | Formula |
| --- | --- |
| `year` | `#months // 12` |
| `month` | `#months % 12` |
| `day` | `#days` |
| `hour` | `#microseconds // (60 * 60 * 1_000_000)` |
| `minute` | `(#microseconds // (60 * 1_000_000)) % 60` |
| `microsecond` | `#microseconds % (60 * 1_000_000)` |

`datepart` also returns centuries, decades, quarters, seconds and milliseconds of an interval. These parts overlap with the six above, so adding them as well gives more than the original interval:

| Part | Formula |
| --- | --- |
| `century` | `datepart('year', interval) // 100` |
| `decade` | `datepart('year', interval) // 10` |
| `quarter` | `datepart('month', interval) // 3 + 1` |
| `second` | `datepart('microsecond', interval) // 1_000_000` |
| `millisecond` | `datepart('microsecond', interval) // 1_000` |

<DocCallout type="tip">
Quarters count from 1. All other parts count from 0.
</DocCallout>

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_005" />

[Part names](../functions/date-and-time.md#part-names) lists all parts that work with an `INTERVAL`.

### Arithmetic with Timestamps, Dates and Intervals

The operators `+` and `-` add an interval to a `TIMESTAMP`, `TIMESTAMPTZ`, `DATE` or `TIME`, or subtract it. A `TIME` wraps around midnight:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_006" />

<DocCallout type="tip">
A `DATE` plus an `INTERVAL` is a `TIMESTAMP`, also when the interval has no microseconds. The date counts as midnight of that day, as if it was cast to `TIMESTAMP` first.
</DocCallout>

The difference of two `TIMESTAMP`s, or of two `TIMESTAMPTZ`s, is an `INTERVAL` with days and microseconds and no months. The difference of two `TIME`s is an `INTERVAL` as well. The difference of two `DATE`s is the number of days between them, as an integer:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_007" />

<DocCallout type="attention">
A part of a difference, taken with `datepart`, is not the same as what `datediff` gives for that unit. `datediff` counts how many times the unit's boundary is crossed between the two values, and for `week` the whole weeks of seven days between them, so the two can differ for every unit. For `TIMESTAMP '2024-05-01 20:00'` and `TIMESTAMP '2024-05-03 08:00'`, the hour part of the difference is 12, and `datediff('hour', ...)` is 36. The day part counts whole 24-hour spans, and `datediff('day', ...)` counts how many times the day changes:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_example_008" />
</DocCallout>

### Equality and Comparison

To compare intervals, SereneDB turns each one into microseconds, counting a day as `24 * 60 * 60 * 1e6` microseconds and a month as 30 days. Intervals that do different things can therefore be equal, and the order of two intervals can flip once they are added to a date:

<SqlLogicTest id="reference/sql/types/date-and-time/interval_comparison" />

`INTERVAL 30 DAYS` equals `INTERVAL 1 MONTH`, but January 1 plus each of them gives different dates. `INTERVAL '30 days 12 hours'` is greater than `INTERVAL 1 MONTH`, but added to January 1 it gives the earlier timestamp.

## Functions {#functions}

[Date and time functions](../functions/date-and-time.md) covers the current time, `date_trunc`, `EXTRACT` and the arithmetic with intervals. [Build and normalize intervals](../functions/date-and-time.md#build-and-normalize-intervals) lists the functions for intervals. [Date format functions](../functions/date-formatting.md) turn dates and timestamps into text and back.
