---
redirect_from:
- /docs/sql/functions/date
- /docs/sql/functions/datepart
- /docs/sql/functions/time
- /docs/sql/functions/timestamp
- /docs/sql/functions/timestamptz
- /docs/sql/functions/interval
title: "Date and time functions: date_part, EXTRACT"
sidebar_label: Date and time functions
description: "Get parts of a date with date_part (datepart) or EXTRACT, round with date_trunc and time_bucket, add intervals and convert time zones in SQL."
sidebar_position: 7
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<a id="date-functions"></a>
<a id="time-functions"></a>
<a id="scalar-timestamp-functions"></a>
<a id="built-in-timestamp-with-time-zone-functions"></a>

Date and time functions return the current date and time, build date and time values from numbers, and take them apart again. Operators add intervals to dates and timestamps and measure the time between two of them.

To get one part of a value, such as the year or the hour, use [`date_part`](#date_part), also called `datepart`, or [`EXTRACT`](#extractfield-from-timestamp).

<SqlLogicTest id="reference/sql/functions/date-and-time/overview" />

The functions work on these types:

- [`DATE`](../types/date-and-time.md): a calendar date.
- [`TIME` and `TIMETZ`](../types/date-and-time.md): a time of day. A `TIMETZ` also has an offset from UTC.
- [`TIMESTAMP` and `TIMESTAMPTZ`](../types/date-and-time.md): a date and a time of day. A `TIMESTAMPTZ` is a moment, shown in the [session time zone](#set-the-session-time-zone).
- [`INTERVAL`](../types/date-and-time.md): a length of time, such as `1 month 3 days 02:00:00`.

To turn values into text with a format string and back, see [date formatting](./date-formatting.md).

## Current date and time

The current date and time are those of the moment the current transaction started, so every call in a transaction returns the same value. Only `statement_timestamp()` returns the start of the current statement, and `clock_timestamp()` and `timeofday()` the time of the call. Dates and times without an offset are in the [session time zone](#set-the-session-time-zone).

| Function | Aliases | Returns | Description |
| :--- | :--- | :--- | :--- |
| `current_date` | `today` | `DATE` | Today's date. |
| `current_time` | `get_current_time` | `TIMETZ` | The time of day, with the offset of the session time zone. |
| `current_timestamp` | `now`, `transaction_timestamp`, `get_current_timestamp` | `TIMESTAMPTZ` | The moment the current transaction started. |
| `localtime` | `current_localtime` | `TIME` | The time of day in the session time zone. |
| `localtimestamp` | `current_localtimestamp` | `TIMESTAMP` | The date and time of day in the session time zone. |
| `statement_timestamp()` | | `TIMESTAMPTZ` | The moment the current statement started. |
| `clock_timestamp()` | | `TIMESTAMPTZ` | The time of the call. It moves on during a statement, so each row can get another value. |
| `timeofday()` | | `TEXT` | The time of the call, in the session time zone, as text such as `Mon Dec 14 09:37:17.662522 2026 UTC`. For a time zone other than UTC the text ends in the offset, such as `+01`. |

<SqlLogicTest id="reference/sql/functions/date-and-time/current" hideResult />

The first five names in the table are written without parentheses. Their aliases are functions called with empty parentheses, and they return the same values:

<SqlLogicTest id="reference/sql/functions/date-and-time/current_aliases" />

### current_date

Returns today's date in the session time zone, as a `DATE`. It can also be written `current_date()`, and is also called `today()`.

### current_time

Returns the time of day the current transaction started, with the offset of the session time zone, as a `TIMETZ`. Also called `get_current_time()`. A number in parentheses rounds it to that many digits of a second, as in `current_time(0)`.

### current_timestamp

Returns the moment the current transaction started, as a `TIMESTAMPTZ`. Also called `now()`, `transaction_timestamp()` and `get_current_timestamp()`.

### localtime

Returns the time of day the current transaction started in the session time zone, as a `TIME`. Also called `current_localtime()`. A number in parentheses rounds it to that many digits of a second, as in `localtime(3)`.

### localtimestamp

Returns the date and time of day the current transaction started in the session time zone, as a `TIMESTAMP`. Also called `current_localtimestamp()`.

### statement_timestamp()

Returns the moment the current statement started, as a `TIMESTAMPTZ`. In a transaction, it changes from one statement to the next.

### today()

Returns today's date in the session time zone, as a `DATE`. Same as `current_date`.

### now()

Returns the moment the current transaction started, as a `TIMESTAMPTZ`. Same as `current_timestamp`.

### transaction_timestamp()

Returns the moment the current transaction started, as a `TIMESTAMPTZ`. Same as `current_timestamp`.

### get_current_timestamp()

Returns the moment the current transaction started, as a `TIMESTAMPTZ`. Same as `current_timestamp`.

### get_current_time()

Returns the time of day the current transaction started, with the offset of the session time zone, as a `TIMETZ`. Same as `current_time`.

### current_localtime()

Returns the time of day the current transaction started in the session time zone, as a `TIME`. Same as `localtime`.

### current_localtimestamp()

Returns the date and time of day the current transaction started in the session time zone, as a `TIMESTAMP`. Same as `localtimestamp`.

### ago(interval)

Returns the start of the current transaction minus the interval, as a `TIMESTAMPTZ`: `ago(INTERVAL '1 day')` equals `now() - INTERVAL '1 day'`.

<SqlLogicTest id="reference/sql/functions/date-and-time/ago" />

## Build dates, times and timestamps

The `make_` functions build a value from numbers, such as a year, a month and a day:

<SqlLogicTest id="reference/sql/functions/date-and-time/make_values" />

A part out of range is an error:

<SqlLogicTest id="reference/sql/functions/date-and-time/make_date_error" />

To join a `DATE` and a `TIME`, add them: the result is a `TIMESTAMP`, as in [Add and subtract](#add-and-subtract).

### make_date

`make_date` builds a date from its three parts, from a count of days, or from a struct:

<SqlLogicTest id="reference/sql/functions/date-and-time/make_date_forms" />

#### make_date(year, month, day)

Returns the `DATE` with the given year, month and day. A negative year is a year BC, as `year(value)` returns it.

#### make_date(days)

Returns the `DATE` that many days after 1970-01-01. A negative count gives a date before it.

#### make_date(date_struct)

Returns the `DATE` from a struct with the fields `year`, `month` and `day`, such as the one `date_part(['year', 'month', 'day'], value)` returns.

### make_time(hour, minute, seconds) {#make_timebigint-bigint-double}

Returns the `TIME` with the given hour, minute and seconds. The seconds can have a fraction.

### make_timestamp(year, month, day, hour, minute, seconds) {#make_timestampbigint-bigint-bigint-bigint-bigint-double}

Returns the `TIMESTAMP` with the given date and time of day. The seconds can have a fraction and are rounded to the microsecond. 60 seconds is the next minute and hour 24 is midnight of the next day; a time past 24:00:00 is an error.

### make_timestamptz

`make_timestamptz` reads the date and time of day in the session time zone, or in the time zone you name:

<SqlLogicTest id="reference/sql/functions/date-and-time/make_timestamptz" />

#### make_timestamptz(year, month, day, hour, minute, seconds) {#make_timestamptzbigint-bigint-bigint-bigint-bigint-double}

Returns the `TIMESTAMPTZ` for the given date and time of day in the session time zone.

#### make_timestamptz(year, month, day, hour, minute, seconds, timezone) {#make_timestamptzbigint-bigint-bigint-bigint-bigint-double-string}

Returns the `TIMESTAMPTZ` for the given date and time of day in the time zone `timezone`, such as `'Asia/Tokyo'`.

An offset, such as `'+02'` or `'-03:30'`, counts hours east of Greenwich, as in `'2024-01-01 12:00:00+02'`. In `AT TIME ZONE '+02'` and in the name of a zone, such as `'UTC+2'`, it counts them west, as in POSIX.

The time zone can also be an abbreviation, such as `'CET'`. An abbreviation has the same offset all year, so in summer `'CET'` gives a moment one hour later than `'Europe/Paris'`:

<SqlLogicTest id="reference/sql/functions/date-and-time/make_timestamptz_abbreviation" />

## Convert to and from Unix time

Unix time counts the time since 1970-01-01 00:00:00 UTC. These functions turn a count of seconds, or of a smaller unit, into a timestamp:

<SqlLogicTest id="reference/sql/functions/date-and-time/from_unix_time" />

`make_timestamp_ns` keeps the nanoseconds:

<SqlLogicTest id="reference/sql/functions/date-and-time/from_unix_time_ns" />

The `epoch` functions count back from a timestamp:

<SqlLogicTest id="reference/sql/functions/date-and-time/to_unix_time" />

They also take a `TIMESTAMPTZ`, a `DATE` and a `TIME`, which counts from midnight. `epoch` also takes an `INTERVAL` and returns its length in seconds:

<SqlLogicTest id="reference/sql/functions/date-and-time/epoch_types" />

### to_timestamp(seconds) {#to_timestampdouble}

Returns the `TIMESTAMPTZ` that many seconds after 1970-01-01 00:00:00 UTC. The seconds can have a fraction. `Infinity` and `-Infinity` give the timestamps `infinity` and `-infinity`.

### make_timestamp(microseconds)

Returns the `TIMESTAMP` that many microseconds after 1970-01-01 00:00:00.

<a id="epoch_msmilliseconds"></a>

### make_timestamp_ms(milliseconds)

Returns the `TIMESTAMP` that many milliseconds after 1970-01-01 00:00:00.

### make_timestamp_ns(nanoseconds)

Returns the `TIMESTAMP` that many nanoseconds after 1970-01-01 00:00:00, with nanosecond precision.

### make_timestamptz(microseconds)

Returns the `TIMESTAMPTZ` that many microseconds after 1970-01-01 00:00:00 UTC.

<a id="epochdate"></a>
<a id="epochinterval"></a>

### epoch(value) {#epochtimestamp}

Returns the seconds since 1970-01-01 00:00:00 as a `DOUBLE`, with the fraction. A `TIMESTAMPTZ` counts from 1970-01-01 00:00:00 UTC, a `TIME` from midnight and a `TIMETZ` from midnight UTC, so `01:00:00+05` gives -14400. For an `INTERVAL`, returns its length in seconds, with a month counted as 30 days and a year as 365.25 days.

### epoch_ms(value) {#epoch_mstimestamp}

Returns the milliseconds since 1970-01-01 00:00:00 as a `BIGINT`, for a `DATE`, `TIMESTAMP` or `TIMESTAMPTZ`. For a `TIME` or `TIME_NS`, returns the whole milliseconds since midnight, and for a `TIMETZ` since midnight UTC.

<a id="epoch_ustimestamptz"></a>

### epoch_us(value) {#epoch_ustimestamp}

Same as `epoch_ms(value)`, in microseconds.

<a id="epoch_nstimestamptz"></a>

### epoch_ns(value) {#epoch_nstimestamp}

Same as `epoch_ms(value)`, in nanoseconds.

<a id="interval-functions"></a>

## Build and normalize intervals

Write a fixed interval as a literal. Build one from numbers with `make_interval` or a `to_` function, or multiply an interval by a number:

<SqlLogicTest id="reference/sql/functions/date-and-time/intervals" />

The functions take column values, so each row can add a different length:

<SqlLogicTest id="reference/sql/functions/date-and-time/interval_from_column" />

### Interval literals

An interval literal is a quoted list of counts and units, such as `INTERVAL '1 year 2 months'`, or a single count and unit, such as `INTERVAL 2 QUARTER`. Its units are the parts from `millennium` to `microsecond` in [Part names](#part-names), under any of their names. A `week` is seven days, and a `quarter` is three months:

<SqlLogicTest id="reference/sql/functions/date-and-time/interval_units" />

The other parts, such as `dow` and `epoch`, are an error in an interval literal:

<SqlLogicTest id="reference/sql/functions/date-and-time/interval_unit_error" />

### make_interval(years, months, weeks, days, hours, mins, secs)

Returns the `INTERVAL` with the given parts. Each part is 0 unless given, so name only the parts you need with `=>`. All parts are whole numbers except `secs`, which can have a fraction.

<SqlLogicTest id="reference/sql/functions/date-and-time/make_interval" />

### Intervals from a count

Each `to_` function returns an `INTERVAL` of the given count of one unit:

<SqlLogicTest id="reference/sql/functions/date-and-time/to_calendar_units" />

<SqlLogicTest id="reference/sql/functions/date-and-time/to_clock_units" />

Hours stay hours, as in `36:00:00`. To turn them into days, see [Normalize intervals](#normalize-intervals).

#### to_millennia(integer)

Returns an `INTERVAL` of that many thousands of years.

#### to_centuries(integer)

Returns an `INTERVAL` of that many hundreds of years.

#### to_decades(integer)

Returns an `INTERVAL` of that many tens of years.

#### to_years(integer)

Returns an `INTERVAL` of that many years.

#### to_quarters(integer)

Returns an `INTERVAL` of that many three-month quarters.

#### to_months(integer)

Returns an `INTERVAL` of that many months.

#### to_weeks(integer)

Returns an `INTERVAL` of that many seven-day weeks.

#### to_days(integer)

Returns an `INTERVAL` of that many days.

#### to_hours(integer)

Returns an `INTERVAL` of that many hours.

#### to_minutes(integer)

Returns an `INTERVAL` of that many minutes.

#### to_seconds(double) {#to_secondsinteger}

Returns an `INTERVAL` of that many seconds. The count can have a fraction.

#### to_milliseconds(double) {#to_millisecondsinteger}

Returns an `INTERVAL` of that many milliseconds. The count can have a fraction.

#### to_microseconds(integer)

Returns an `INTERVAL` of that many microseconds.

### Normalize intervals

An interval keeps its months, days and time of day apart: `INTERVAL '50 hours'` stays 50 hours. These functions move whole units up:

<SqlLogicTest id="reference/sql/functions/date-and-time/justify" />

#### justify_days(interval)

Returns the interval with each 30 days turned into a month.

#### justify_hours(interval)

Returns the interval with each 24 hours turned into a day.

#### justify_interval(interval)

Returns the interval with each 24 hours turned into a day and each 30 days into a month, and with all its parts given the same sign: `1 month -1 hour` becomes `29 days 23:00:00`.

#### normalized_interval(interval)

Returns the interval with each 24 hours turned into a day and each 30 days into a month. Two intervals are equal when their normalized forms are equal, so `INTERVAL '30 days' = INTERVAL '1 month'` is true:

<SqlLogicTest id="reference/sql/functions/date-and-time/normalized_compare" />

## Extract parts of a date or time

`EXTRACT`, `date_part` and the [part functions](#part-functions) return one part of a value, such as its year or its hour:

<SqlLogicTest id="reference/sql/functions/date-and-time/extract" />

Most parts are `BIGINT` whole numbers. `second` drops the fraction of a second, and `millisecond` and `microsecond` count the seconds together with their fraction. `epoch` and `julian` are `DOUBLE` values with a fraction.

<a id="extractpart-from-date"></a>
<a id="extractpart-from-time"></a>
<a id="extractpart-from-interval"></a>
<a id="extractfield-from-timestamptz"></a>

### extract(part FROM value) {#extractfield-from-timestamp}

Returns one part of the value. The part is a name from [Part names](#part-names), such as `YEAR` in `EXTRACT(YEAR FROM order_date)`. It can also be quoted text, as in `EXTRACT('year' FROM order_date)`.

### date_part

`date_part` takes the part as text. Given a list of parts, it returns all of them in one struct:

<SqlLogicTest id="reference/sql/functions/date-and-time/date_part_list" />

<a id="date_partpart-date"></a>
<a id="date_partpart-time"></a>
<a id="date_partpart-interval"></a>
<a id="date_partpart-timestamptz"></a>

#### date_part(part, value) {#date_partpart-timestamp}

Returns one part of the value: `date_part('year', d)` equals `EXTRACT(YEAR FROM d)`. Also called `datepart`.

<a id="date_partpart--timestamptz"></a>

#### date_part(part_list, value) {#date_partpart--timestamp}

Returns a struct with a field for each part in the list, such as `date_part(['year', 'month'], d)`. The list must be a constant.

<a id="datepartpart-interval"></a>

#### datepart(part, value)

Same as `date_part`.

<a id="part-specifiers-usable-as-date-part-specifiers-and-in-intervals"></a>
<a id="part-specifiers-only-usable-as-date-part-specifiers"></a>

### Part names

These are the parts, with the other names each one accepts. Names are case-insensitive.

| Part | Also accepted | Meaning |
| :--- | :--- | :--- |
| `millennium` | `mil`, `millennia`, `millenium`, `millenniums`, `mils` | The millennium. The third one began on 2001-01-01. |
| `century` | `c`, `cent`, `centuries` | The century. The 21st one began on 2001-01-01. |
| `decade` | `dec`, `decades`, `decs` | The year divided by 10. |
| `year` | `y`, `years`, `yr`, `yrs` | The year. |
| `quarter` | `quarters` | The quarter of the year, 1 to 4. |
| `month` | `mon`, `mons`, `months` | The month, 1 to 12. |
| `week` | `w`, `weekofyear`, `weeks` | The ISO 8601 week of the year, 1 to 53. |
| `day` | `d`, `dayofmonth`, `days` | The day of the month. |
| `hour` | `h`, `hours`, `hr`, `hrs` | The hour, 0 to 23. |
| `minute` | `m`, `min`, `mins`, `minutes` | The minute, 0 to 59. |
| `second` | `s`, `sec`, `seconds`, `secs` | The whole seconds, 0 to 59. |
| `millisecond` | `milliseconds`, `ms`, `msec`, `msecond`, `mseconds`, `msecs` | The seconds with their fraction, in milliseconds. |
| `microsecond` | `microseconds`, `us`, `usec`, `usecond`, `useconds`, `usecs` | The seconds with their fraction, in microseconds. |
| `epoch` | | The seconds since 1970-01-01 00:00:00, with the fraction. See [`epoch(value)`](#epochtimestamp). |
| `dow` | `dayofweek`, `weekday` | The day of the week, from 0 for Sunday to 6 for Saturday. |
| `isodow` | | The ISO 8601 day of the week, from 1 for Monday to 7 for Sunday. |
| `doy` | `dayofyear` | The day of the year, 1 to 366. |
| `yearweek` | | The ISO year and week as one number, such as 202409 for week 9 of 2024. |
| `isoyear` | | The ISO 8601 year the week belongs to. |
| `era` | | 1 for dates AD, 0 for dates BC. |
| `julian` | `jd` | The Julian day number, with the time of day as a fraction. |
| `timezone` | | The offset from UTC in seconds, positive east of UTC. |
| `timezone_hour` | | The hours of the offset from UTC. |
| `timezone_minute` | | The minutes of the offset from UTC. |

Each part of one timestamp:

<SqlLogicTest id="reference/sql/functions/date-and-time/part_values" />

The parts a value has depend on its type:

- `DATE`: every part except the time zone parts. Its time of day parts are 0.
- `TIMESTAMP` and `TIMESTAMPTZ`: every part. A `TIMESTAMPTZ` is taken apart in the session time zone, and a `TIMESTAMP` has an offset of 0.
- `TIME` and `TIMETZ`: the parts from `hour` to `microsecond`, `epoch` and the time zone parts. A `TIME` has an offset of 0.
- `INTERVAL`: the parts from `millennium` to `microsecond` except `week`, and `epoch`.

This example takes the parts of a `TIME` and of an `INTERVAL`. An interval of `14 months` has the year 1 and the month 2:

<SqlLogicTest id="reference/sql/functions/date-and-time/parts_by_type" />

A part the type doesn't have is an error:

<SqlLogicTest id="reference/sql/functions/date-and-time/part_error" />

<a id="date-part-extraction-functions"></a>

## Part functions

Each part in [Part names](#part-names) has a function that returns it, such as `year(d)` for `date_part('year', d)`. The function takes the same types as the part and returns a `BIGINT`, except `julian`, which returns a `DOUBLE`. The `epoch` function is in [Convert to and from Unix time](#convert-to-and-from-unix-time).

### Year, month and day

<SqlLogicTest id="reference/sql/functions/date-and-time/calendar_parts" />

Centuries and millennia start in the years that end in 01:

<SqlLogicTest id="reference/sql/functions/date-and-time/century_boundaries" />

#### year(value) {#yeardate}

Returns the year. Years BC are negative and there is no year 0: 1 BC is -1.

#### quarter(value) {#quarterdate}

Returns the quarter of the year, 1 to 4.

#### month(value) {#monthdate}

Returns the month, 1 to 12.

#### day(value) {#daydate}

Returns the day of the month, 1 to 31. Same as `dayofmonth`.

#### dayofmonth(value) {#dayofmonthdate}

Returns the day of the month, 1 to 31. Same as `day`.

#### dayofyear(value) {#dayofyeardate}

Returns the day of the year, 1 to 366.

#### decade(value) {#decadedate}

Returns the year divided by 10, rounded down: 202 for 2024.

<a id="centurytimestamp"></a>

#### century(value) {#centurydate}

Returns the century: 21 for the years 2001 to 2100.

#### millennium(value) {#millenniumdate}

Returns the millennium: 3 for the years 2001 to 3000.

#### era(value) {#eradate}

Returns 1 for dates AD and 0 for dates BC.

<SqlLogicTest id="reference/sql/functions/date-and-time/era_bc" />

<a id="juliantimestamp"></a>

#### julian(value) {#juliandate}

Returns the Julian day number as a `DOUBLE`, with the time of day as a fraction.

### Weeks and days of the week

Weeks follow ISO 8601. A week starts on Monday and belongs to the year that holds its Thursday, so the first days of January can fall in the last week of the year before:

<SqlLogicTest id="reference/sql/functions/date-and-time/week_parts" />

#### week(value) {#weekdate}

Returns the ISO 8601 week of the year, 1 to 53. Same as `weekofyear`.

#### weekofyear(value) {#weekofyeardate}

Returns the ISO 8601 week of the year, 1 to 53. Same as `week`.

#### isoyear(value) {#isoyeardate}

Returns the ISO 8601 year the week belongs to.

#### yearweek(value) {#yearweekdate}

Returns the ISO year times 100 plus the ISO week: 202409 for week 9 of 2024.

#### dayofweek(value) {#dayofweekdate}

Returns the day of the week, from 0 for Sunday to 6 for Saturday. Same as `weekday`.

#### weekday(value) {#weekdaydate}

Returns the day of the week, from 0 for Sunday to 6 for Saturday. Same as `dayofweek`.

#### isodow(value) {#isodowdate}

Returns the ISO 8601 day of the week, from 1 for Monday to 7 for Sunday.

### Time of day

<SqlLogicTest id="reference/sql/functions/date-and-time/time_parts" />

#### hour(value) {#hourdate}

Returns the hour, 0 to 23.

#### minute(value) {#minutedate}

Returns the minute, 0 to 59.

#### second(value) {#seconddate}

Returns the whole seconds, 0 to 59.

#### millisecond(value) {#milliseconddate}

Returns the seconds with their fraction, in milliseconds: 30250 for 30.25 seconds.

#### microsecond(value) {#microseconddate}

Returns the seconds with their fraction, in microseconds.

#### nanosecond(value)

Returns the seconds with their fraction, in nanoseconds. It takes the same types as `microsecond`.

### Day and month names

<SqlLogicTest id="reference/sql/functions/date-and-time/names" />

<a id="daynametimestamp"></a>

#### dayname(value) {#daynamedate}

Returns the English name of the day of the week as text, such as `Saturday`.

<a id="monthnametimestamp"></a>

#### monthname(value) {#monthnamedate}

Returns the English name of the month as text, such as `February`.

<a id="last_daytimestamp"></a>
<a id="last_daytimestamptz"></a>

#### last_day(value) {#last_daydate}

Returns the last day of the value's month, as a `DATE`.

#### days_in_month(value) {#days_in_monthdate}

Returns the number of days in the value's month, as a `BIGINT`.

### Time zone offset

<SqlLogicTest id="reference/sql/functions/date-and-time/timezone_parts" />

For a `TIMESTAMPTZ`, the offset is the one the session time zone has at that moment, so it follows daylight saving time:

<SqlLogicTest id="reference/sql/functions/date-and-time/timezone_parts_session" />

#### timezone(value) {#timezonedate}

Returns the offset from UTC in seconds, positive east of UTC.

#### timezone_hour(value) {#timezone_hourdate}

Returns the hours of the offset from UTC.

#### timezone_minute(value) {#timezone_minutedate}

Returns the minutes of the offset from UTC.

## Truncate and bucket

`date_trunc` rounds a value down to the start of a unit, such as its hour or its month. `time_bucket` rounds it down to the start of a bucket of a fixed width, such as 15 minutes, to group rows by time.

### date_trunc

<SqlLogicTest id="reference/sql/functions/date-and-time/date_trunc" />

A `DATE` truncates to a `TIMESTAMP`: cast the result to get a `DATE` back. An `INTERVAL` truncates to an `INTERVAL`:

<SqlLogicTest id="reference/sql/functions/date-and-time/date_trunc_types" />

<a id="date_truncpart-date"></a>
<a id="date_truncpart-timestamptz"></a>

#### date_trunc(part, value) {#date_truncpart-timestamp}

Returns the value rounded down to the start of the part. The part is one of the parts from `millennium` to `microsecond` in [Part names](#part-names), or `isoyear`. Weeks and ISO years start on a Monday. A century starts with a year that ends in 01 and a millennium with one that ends in 001, such as 2001-01-01, as the `century` and `millennium` parts count them. The value is a date, a timestamp or an interval, and a `TIMESTAMPTZ` is rounded in the session time zone. When the clocks go back, each of the two repeated hours keeps its own start. Also called `datetrunc`.

#### date_trunc(part, timestamptz, timezone)

Returns the `TIMESTAMPTZ` rounded down to the start of the part in the time zone `timezone`.

<SqlLogicTest id="reference/sql/functions/date-and-time/date_trunc_tz" />

#### datetrunc(part, value)

Same as `date_trunc(part, value)`.

### time_bucket

`time_bucket` gives each value the start of the bucket it falls in, ready for `GROUP BY`:

<SqlLogicTest id="reference/sql/functions/date-and-time/time_bucket" />

Buckets count from an origin. By default, buckets of days or smaller units count from Monday 2000-01-03, so weekly buckets start on Mondays. Buckets of months or years count from 2000-01-01:

<SqlLogicTest id="reference/sql/functions/date-and-time/time_bucket_defaults" />

#### time_bucket(bucket_width, value)

Returns the start of the bucket of width `bucket_width` that holds the value. It takes a date, a time of day or a timestamp, and returns the same type. A `TIMESTAMPTZ` is bucketed in UTC.

<a id="time_bucketbucket_width-date-offset"></a>
<a id="time_bucketbucket_width-timestamptz-offset"></a>

#### time_bucket(bucket_width, value, offset) {#time_bucketbucket_width-timestamp-offset}

Moves the buckets later by the interval `offset`: with a width of 1 day and an offset of 6 hours, each bucket starts at 06:00.

<a id="time_bucketbucket_width-date-origin"></a>
<a id="time_bucketbucket_width-timestamptz-origin"></a>

#### time_bucket(bucket_width, value, origin) {#time_bucketbucket_width-timestamp-origin}

Starts the buckets at `origin`, a value of the same type as `value`. Every bucket starts a whole number of widths before or after it.

<SqlLogicTest id="reference/sql/functions/date-and-time/time_bucket_offset" />

#### time_bucket(bucket_width, timestamptz, timezone)

Buckets a `TIMESTAMPTZ` in the time zone `timezone`, so daily buckets start at midnight there.

#### time_bucket(bucket_width, timestamptz, timezone, origin)

Buckets a `TIMESTAMPTZ` in the time zone `timezone`, with the buckets starting at `origin`.

<SqlLogicTest id="reference/sql/functions/date-and-time/time_bucket_timezone" />

### date_bin(stride, source, origin)

Returns the start of the bin of width `stride` that holds `source`, with the bins counted from `origin`. Both are a `TIMESTAMP`, or both a `TIMESTAMPTZ`.

<SqlLogicTest id="reference/sql/functions/date-and-time/date_bin" />

<a id="timestamp-table-functions"></a>
<a id="timestamp-with-time-zone-table-functions"></a>

## Generate a series of timestamps

`generate_series` and `range` return a row for each step from a start to a stop. `generate_series` includes the stop, and `range` ends before it:

<SqlLogicTest id="reference/sql/functions/date-and-time/generate_series" />

<SqlLogicTest id="reference/sql/functions/date-and-time/range" />

Each step adds the interval to the previous value, so a monthly series that starts on the 31st moves to the 29th after February. `last_day` gives the month ends:

<SqlLogicTest id="reference/sql/functions/date-and-time/generate_series_months" />

A `TIMESTAMPTZ` series steps in the session time zone, so daily steps keep the time of day across a daylight saving change:

<SqlLogicTest id="reference/sql/functions/date-and-time/generate_series_tz" />

In a `SELECT` list, `generate_series` returns a row for each value, and `range` returns all values in one list:

<SqlLogicTest id="reference/sql/functions/date-and-time/range_list" />

The start and the stop must be finite. An infinite bound is an error:

<SqlLogicTest id="reference/sql/functions/date-and-time/series_infinite_error" />

### generate_series(timestamp, timestamp, interval)

Returns a row for each `TIMESTAMP` from the start to the stop, both included, in steps of the interval. A `DATE` start and stop give `TIMESTAMP` rows too.

### generate_series(timestamptz, timestamptz, interval)

Returns a row for each `TIMESTAMPTZ` from the start to the stop, both included, stepping in the session time zone.

### range(timestamp, timestamp, interval)

Same as `generate_series(timestamp, timestamp, interval)`, without the stop.

### range(timestamptz, timestamptz, interval)

Same as `generate_series(timestamptz, timestamptz, interval)`, without the stop.

<a id="date-operators"></a>
<a id="time-operators"></a>
<a id="interval-operators"></a>
<a id="timestamp-operators"></a>
<a id="timestamp-with-time-zone-operators"></a>

## Add and subtract

Add an interval to move a date or a timestamp, and subtract two values to get the time between them:

<SqlLogicTest id="reference/sql/functions/date-and-time/date_operators" />

<SqlLogicTest id="reference/sql/functions/date-and-time/timestamp_operators" />

<SqlLogicTest id="reference/sql/functions/date-and-time/interval_operators" />

| Operator | Returns |
| :--- | :--- |
| `DATE + INTEGER`, `DATE - INTEGER` | `DATE`, that many days later or earlier |
| `DATE - DATE` | `BIGINT`, the days between the two dates |
| `DATE + INTERVAL`, `DATE - INTERVAL` | `TIMESTAMP` |
| `DATE + TIME` | `TIMESTAMP` |
| `DATE + TIMETZ` | `TIMESTAMPTZ` |
| `TIMESTAMP + INTERVAL`, `TIMESTAMP - INTERVAL` | `TIMESTAMP` |
| `TIMESTAMP - TIMESTAMP`, `TIMESTAMPTZ - TIMESTAMPTZ` | `INTERVAL`, the elapsed time in days of 24 hours |
| `TIMESTAMPTZ + INTERVAL`, `TIMESTAMPTZ - INTERVAL` | `TIMESTAMPTZ`, counted in the session time zone |
| `TIME + INTERVAL`, `TIME - INTERVAL` | `TIME`, wrapping around midnight |
| `TIME - TIME` | `INTERVAL`, negative if the second one is later |
| `TIMETZ + INTERVAL`, `TIMETZ - INTERVAL` | `TIMETZ` |
| `INTERVAL + INTERVAL`, `INTERVAL - INTERVAL` | `INTERVAL` |
| `INTERVAL * number`, `number * INTERVAL`, `INTERVAL / number` | `INTERVAL` |
| `-INTERVAL` | `INTERVAL` |

`+` also takes its two values in the other order, as in `INTERVAL '1 day' + DATE '2024-02-29'`.

In place of an `INTERVAL`, an operator or a function also takes a `TIME`, which counts as the time since midnight. So `TIME '01:30' * 2` is the interval `03:00:00`, and `TIMESTAMP '2024-02-29 12:00:00' - TIME '01:30'` is `2024-02-29 10:30:00`.

With a `TIMESTAMPTZ`, each part of the interval moves its own field of the date and time, in the session time zone. In `America/Los_Angeles`, adding `INTERVAL '1 day'` to noon on March 9, 2024 gives noon on March 10, while adding `INTERVAL '24 hours'` gives 13:00, because the clocks go forward that night.

Adding months or years keeps the day of the month. When the target month is shorter, the result is its last day:

<SqlLogicTest id="reference/sql/functions/date-and-time/month_end" />

An interval with several parts is applied in a fixed order: first the months, then the days, then the time. Subtraction from a `TIMESTAMP` uses the same order:

<SqlLogicTest id="reference/sql/functions/date-and-time/interval_order" />

So January 30 plus `1 month 1 day` is March 1: the month comes first and gives February 29, and the day then gives March 1.

Subtracting an interval from a `TIMESTAMPTZ`, or adding one with a negative part, applies the time before the months and days. Near the end of a month, the result can then differ by a day from the same `TIMESTAMP` arithmetic.

Adding days, months or years to a `TIMESTAMPTZ` keeps the time of day in the session time zone, as in [Daylight saving time](#daylight-saving-time).

### date_add(value, interval) {#date_adddate-interval}

Returns the value plus the interval, the same as `value + interval`. A `DATE` gives a `TIMESTAMP`.

<SqlLogicTest id="reference/sql/functions/date-and-time/date_add" />

#### date_add(timestamptz, interval, timezone)

Returns the `TIMESTAMPTZ` plus the interval, counted in the time zone `timezone`. When the clocks change that night, a day is not 24 hours:

<SqlLogicTest id="reference/sql/functions/date-and-time/date_add_zone" />

### date_subtract

<SqlLogicTest id="reference/sql/functions/date-and-time/date_subtract" />

#### date_subtract(timestamptz, interval)

Returns the `TIMESTAMPTZ` minus the interval, counted in the session time zone. Same as `timestamptz - interval`.

#### date_subtract(timestamptz, interval, timezone)

Returns the `TIMESTAMPTZ` minus the interval, counted in the time zone `timezone`.

## Differences between dates and times

Subtracting two values gives an interval or a count of days. `date_diff` and `date_sub` count a unit of your choice, and `age` gives the years, months and days between two timestamps.

<a id="date_diffpart-starttime-endtime"></a>
<a id="date_diffpart-starttimestamp-endtimestamp"></a>
<a id="date_diffpart-starttimestamptz-endtimestamptz"></a>

### date_diff(part, startdate, enddate)

Returns how many boundaries of the part lie between `startdate` and `enddate`, as a `BIGINT`: from December 31 to January 1 is one year. The result is negative when `enddate` is the earlier one. Also called `datediff`.

<SqlLogicTest id="reference/sql/functions/date-and-time/date_diff" />

The part is one of the parts from `millennium` to `microsecond` in [Part names](#part-names), or `isoyear`. A century starts with a year that ends in 01 and a millennium with one that ends in 001, as in `date_trunc`. The two values are dates, timestamps or times of day, and for times of day the part is one of `hour` to `microsecond`. `TIMESTAMPTZ` values are compared in the session time zone, and their hours and smaller parts count elapsed time: when the clocks go forward at night, midnight to 6 o'clock is 5 hours.

Between two times of day:

<SqlLogicTest id="reference/sql/functions/date-and-time/date_diff_time" />

For `week`, `date_diff` counts whole weeks of seven days:

<SqlLogicTest id="reference/sql/functions/date-and-time/date_diff_weeks" />

### datediff(part, startdate, enddate)

Same as `date_diff`.

<a id="date_subpart-starttime-endtime"></a>
<a id="date_subpart-starttimestamp-endtimestamp"></a>
<a id="date_subpart-starttimestamptz-endtimestamptz"></a>

### date_sub(part, startdate, enddate)

Returns how many whole parts fit between `startdate` and `enddate`, as a `BIGINT`: from December 31 to January 1 is zero years. The result is negative when `enddate` is the earlier one. A month counts once `enddate` reaches the day of the month of `startdate`, or the last day of its month. It takes the same parts and values as `date_diff`. Also called `datesub`.

<SqlLogicTest id="reference/sql/functions/date-and-time/date_sub" />

### datesub(part, startdate, enddate)

Same as `date_sub`.

### age

<SqlLogicTest id="reference/sql/functions/date-and-time/age" />

<a id="agetimestamptz-timestamptz"></a>

#### age(timestamp, timestamp)

Returns the `INTERVAL` from the second timestamp to the first, in whole years, months and days and the time left over. It takes two `TIMESTAMP` or two `TIMESTAMPTZ` values.

Two `TIMESTAMPTZ` values are compared in the session time zone. In `America/Los_Angeles`, noon on March 1 to noon on July 1 is 4 months, even though the clocks go forward in between. In UTC, the same two moments are an hour short of 4 months:

<SqlLogicTest id="reference/sql/functions/date-and-time/age_time_zone" />

<a id="agetimestamptz"></a>

#### age(timestamp)

Returns the `INTERVAL` from the timestamp to midnight of the current date, the same as `age(current_date::TIMESTAMP, timestamp)`. For a `TIMESTAMPTZ`, the midnight is the one in the session time zone, the same as `age(current_date::TIMESTAMPTZ, timestamptz)`.

## Compare dates and times

Dates, times and intervals compare with the usual operators, such as `<` and `=`. The functions below pick the latest or the earliest value, check whether two periods overlap, and check for infinite values.

<a id="greatestdate-date"></a>
<a id="greatesttimestamptz-timestamptz"></a>

### greatest(value, ...) {#greatesttimestamp-timestamp}

Returns the latest of its arguments, leaving out NULLs.

<a id="leastdate-date"></a>
<a id="leasttimestamptz-timestamptz"></a>

### least(value, ...) {#leasttimestamp-timestamp}

Returns the earliest of its arguments, leaving out NULLs.

<SqlLogicTest id="reference/sql/functions/date-and-time/greatest_least" />

### OVERLAPS

`(start1, end1) OVERLAPS (start2, end2)` returns true when two periods share some time. A period is a start and an end, or a start and an `INTERVAL`. It includes its start and leaves out its end, so two periods that only touch don't overlap.

<SqlLogicTest id="reference/sql/functions/date-and-time/overlaps" />

<a id="isfinitedate"></a>
<a id="isfinitetimestamptz"></a>

### isfinite(value) {#isfinitetimestamp}

Returns true when a `DATE`, `TIMESTAMP` or `TIMESTAMPTZ` is finite, and false for `infinity` and `-infinity`. An `INTERVAL` is always finite.

<a id="isinfdate"></a>
<a id="isinftimestamptz"></a>

### isinf(value) {#isinftimestamp}

Returns true when a `DATE`, `TIMESTAMP` or `TIMESTAMPTZ` is `infinity` or `-infinity`. The parts of such a value are NULL.

<SqlLogicTest id="reference/sql/functions/date-and-time/infinity" />

<a id="infinities"></a>

### Infinite values

A `DATE`, `TIMESTAMP` or `TIMESTAMPTZ` can be `infinity` or `-infinity`. Adding or subtracting days or an interval leaves such a value as it is, and the difference of two dates or timestamps is an error when one is infinite. Functions that return a date or a timestamp, such as `greatest`, `date_trunc` and `time_bucket`, return the infinite value too:

<SqlLogicTest id="reference/sql/functions/date-and-time/infinite_values" />

Functions that need the parts of the value, such as `year`, `dayname` and `date_diff`, return NULL:

<SqlLogicTest id="reference/sql/functions/date-and-time/infinite_parts" />

`generate_series` and `range` don't take an infinite start or stop, as in [Generate a series of timestamps](#generate-a-series-of-timestamps).

### timetz_byte_comparable(timetz)

Returns a [`UBIGINT`](../types/numeric.md) that sorts `TIMETZ` values in the same order as `ORDER BY` on the values themselves. Clients receive it as a `numeric`.

<SqlLogicTest id="reference/sql/functions/date-and-time/timetz_sort_key" />

<a id="time-zone-aware-timestamp-with-time-zone-functions"></a>
<a id="time-zone-aware-timestamp-without-time-zone-functions"></a>
<a id="timestamp-with-time-zone-strings"></a>

## Time zones

A `TIMESTAMPTZ` is a moment in time. SereneDB shows it, takes it apart and truncates it in the session time zone, which the `TimeZone` setting holds for each session. Its default is `Etc/UTC`.

### Set the session time zone

Set `TimeZone` to a time zone name, and `RESET TimeZone` to go back to the default. `SET TIME ZONE 'Asia/Tokyo'` is the same as `SET TimeZone = 'Asia/Tokyo'`.

<SqlLogicTest id="reference/sql/functions/date-and-time/set_time_zone" />

### AT TIME ZONE

`AT TIME ZONE` converts between a moment and the wall-clock time in a time zone. It takes the same zone names as `timezone`: IANA names such as `'Europe/Berlin'` and abbreviations such as `'PDT'`, in any letter case:

- `timestamp AT TIME ZONE zone` reads the `TIMESTAMP` as the wall-clock time in `zone` and returns that moment as a `TIMESTAMPTZ`.
- `timestamptz AT TIME ZONE zone` returns the wall-clock time in `zone` at that moment, as a `TIMESTAMP`.
- `date AT TIME ZONE zone` does the same for the start of the day in the session time zone.
- `timetz AT TIME ZONE zone` returns the same moment as a `TIMETZ` with the offset `zone` has on the current date.

`AT LOCAL` is `AT TIME ZONE` with the session time zone.

<SqlLogicTest id="reference/sql/functions/date-and-time/at_time_zone" />

The zone can also be an offset from UTC with a sign, such as `'+02'` or `'-05:30'`. A plus sign means west of UTC, so `'+02'` is two hours behind UTC, and a minus sign means east of UTC. Letters before the sign don't change that: `'UTC+02'` and `'GMT+02'` are two hours behind UTC, too:

<SqlLogicTest id="reference/sql/functions/date-and-time/at_time_zone_offsets" />

An offset without a sign, such as `'0200'`, is an error:

<SqlLogicTest id="reference/sql/functions/date-and-time/at_time_zone_error" />

An `INTERVAL` as the zone is the offset itself, so `INTERVAL '2 hours'` is two hours ahead of UTC. An interval with days or months is an error:

<SqlLogicTest id="reference/sql/functions/date-and-time/at_time_zone_interval" />

### timezone

The `timezone` function does the same as `AT TIME ZONE`:

<SqlLogicTest id="reference/sql/functions/date-and-time/timezone_function" />

#### timezone(zone, timestamp) {#timezonetext-timestamp}

Reads the `TIMESTAMP` as the wall-clock time in `zone` and returns that moment as a `TIMESTAMPTZ`. Same as `timestamp AT TIME ZONE zone`.

#### timezone(zone, timestamptz) {#timezonetext-timestamptz}

Returns the wall-clock time in `zone` at that moment, as a `TIMESTAMP`. Same as `timestamptz AT TIME ZONE zone`. A `DATE` stands for the start of the day in the session time zone.

#### timezone(zone, timetz)

Returns the same moment as a `TIMETZ` with the offset of `zone`. Same as `timetz AT TIME ZONE zone`.

#### timezone(offset, timetz)

Returns the same moment as a `TIMETZ` with the fixed offset `offset`, an `INTERVAL` such as `INTERVAL '3 hours'`. Same as `timetz AT TIME ZONE offset`. With a `TIMESTAMP` or a `TIMESTAMPTZ`, the offset works like a zone name.

<a id="daylight-saving-time-dst-transitions"></a>

### Daylight saving time

Adding days, months or years to a `TIMESTAMPTZ` keeps the wall-clock time in the session time zone. Adding hours adds elapsed time. On the day the clocks go forward, a day is 23 hours long:

<SqlLogicTest id="reference/sql/functions/date-and-time/dst" />

Subtracting one `TIMESTAMPTZ` from another gives the elapsed time, the same in every time zone. So noon to noon across the change is 23 hours, while [`age`](#age) counts the day of the session time zone:

<SqlLogicTest id="reference/sql/functions/date-and-time/dst_subtract" />

On the days the clocks change, some wall-clock times are skipped and others occur twice. When a `TIMESTAMP` is read in a time zone, with a cast to `TIMESTAMPTZ`, `timezone` or `AT TIME ZONE`, a time in the skipped hour moves one hour later. A time in the repeated hour gets the offset that applies after the clocks go back. Adding days that land in the skipped hour also moves the result one hour later:

<SqlLogicTest id="reference/sql/functions/date-and-time/dst_local_times" />

Two moments an hour apart show the same wall-clock time in the repeated hour. `date_part` with a list of parts returns the offset along with the hour, which keeps the two moments apart:

<SqlLogicTest id="reference/sql/functions/date-and-time/dst_repeated_hour" />

### Time zone names

Time zones have names such as `Europe/Berlin` and `America/New_York`. The `pg_timezone_names` view lists them with their UTC offset at the current time:

<SqlLogicTest id="reference/sql/functions/date-and-time/time_zone_names" />

[Time zones](../types/date-and-time.md) has more on the names and their abbreviations.

<a id="calendars"></a>

### Calendar

The `Calendar` [setting](../../settings.md#session-and-postgresql-compatibility) picks the calendar for the parts of a `TIMESTAMPTZ`. Its default is `gregorian`, and `icu_calendar_names()` lists the calendars. `EXTRACT`, `date_part` and the part functions take a `TIMESTAMPTZ` apart in that calendar: with `japanese`, `era` gives the Japanese era and `year` the year within it. The parts of a `DATE` and a `TIMESTAMP` stay Gregorian. A `TIMESTAMPTZ` is shown, and formatted by `strftime`, in the calendar's own years and months: with `islamic`, `TIMESTAMPTZ '2024-07-15 12:00:00+00'` is shown as `1446-01-10 12:00:00+00`. `to_char` formats in the Gregorian calendar. The `japanese` calendar has the Gregorian months and days, so its values are shown as in `gregorian`:

<SqlLogicTest id="reference/sql/functions/date-and-time/calendar" />

Some calendars cover a smaller range than `TIMESTAMPTZ`. When the calendar cannot represent the input date, truncating it to the start of the month or year raises a range error. Use `TRY(date_trunc('year', ts))` to return `NULL` for those rows.

## Format and parse

`strftime` writes a date or a timestamp as text, and `strptime` reads text into a timestamp. Both use format strings such as `%d/%m/%Y`, described in [Format specifiers](./date-formatting.md#format-specifiers).

Text in ISO 8601 form casts to a date or a timestamp without a format, and back:

<SqlLogicTest id="reference/sql/functions/date-and-time/cast_text" />

<a id="strftimedate-format"></a>
<a id="strftimetimestamptz-format"></a>

### strftime(value, format) {#strftimetimestamp-format}

Returns a `DATE`, `TIMESTAMP` or `TIMESTAMPTZ` as text in the given format. The format can also come first, as in `strftime(format, value)`.

<SqlLogicTest id="reference/sql/functions/date-and-time/strftime" />

A `TIMESTAMPTZ` is written in the session time zone, and `%Z` writes the name of the zone:

<SqlLogicTest id="reference/sql/functions/date-and-time/strftime_tz" />

### strptime(text, format)

Returns the `TIMESTAMP` that the text holds in the given format. With `%z` or `%Z` in the format, returns a `TIMESTAMPTZ`. `%z` reads an offset such as `+02:00`, and `%Z` reads a time zone name such as `Europe/Berlin` or an abbreviation such as `PST`. For `%Z`, unlike everywhere else, `GMT+0200` and `UTC+02` are two hours ahead of UTC, as JavaScript writes dates.

<SqlLogicTest id="reference/sql/functions/date-and-time/strptime" />

Text that doesn't match the format is an error:

<SqlLogicTest id="reference/sql/functions/date-and-time/strptime_error" />

### strptime(text, format_list) {#strptimetext-format-list}

Tries the formats of the list in order and returns the timestamp from the first one that matches.

<SqlLogicTest id="reference/sql/functions/date-and-time/strptime_list" />

### try_strptime(text, format)

Same as `strptime(text, format)`, but returns `NULL` for text that doesn't match. With `'%Y-%m-%d'`, `'0000-00-00'` returns `NULL` because both the month and day are invalid. A valid date in year `0000` falls in 1 BC.

### try_strptime(text, format_list) {#try_strptimetext-format-list}

Same as `strptime(text, format_list)`, but returns NULL when no format matches.

<SqlLogicTest id="reference/sql/functions/date-and-time/try_strptime" />

### Templates

`to_char`, `to_date` and `to_timestamp(text, template)` read and write text with templates such as `YYYY-MM-DD`. See [Template patterns](./date-formatting.md#template-patterns).

## Pause execution

These functions wait before they return, which helps scripts and tests that need a delay:

<SqlLogicTest id="reference/sql/functions/date-and-time/sleep" />

### pg_sleep(seconds)

Waits for the given number of seconds, which can have a fraction.

### pg_sleep_for(interval)

Waits for the length of the interval.

### pg_sleep_until(timestamptz)

Waits until the given moment. Inside a transaction it counts from the start of the transaction, so a call that comes later in the transaction sleeps past that moment.
