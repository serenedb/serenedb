---
blurb: Timestamps represent points in time.
redirect_from:
    - /docs/preview/sql/data_types/timestamp
    - /docs/stable/sql/data_types/timestamp
title: "Timestamp Types: TIMESTAMP, TIMESTAMPTZ and time zones"
sidebar_label: Timestamp Types
description: "Store date and time values in TIMESTAMP or TIMESTAMPTZ, from second to nanosecond precision. Convert strings with time zone names and set the session TimeZone."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";
import useBaseUrl from "@docusaurus/useBaseUrl";

Timestamps represent points in time. As such, they combine [`DATE`](../../sql/data_types/date.md) and [`TIME`](../../sql/data_types/time.md) information.
They can be created using the type name followed by a string formatted according to the ISO 8601 format, `YYYY-MM-DD hh:mm:ss[.zzzzzzzzz][+-TT[:tt]]`, which is also the format we use in this documentation. Decimal places beyond the supported precision are ignored.

## Timestamp Types

| Name           | Aliases                                   | Description                                          |
| :------------- | :---------------------------------------- | :--------------------------------------------------- |
| `TIMESTAMP_NS` |                                           | Naive timestamp with nanosecond precision            |
| `TIMESTAMP`    | `DATETIME`, `TIMESTAMP WITHOUT TIME ZONE` | Naive timestamp with microsecond precision           |
| `TIMESTAMP_MS` |                                           | Naive timestamp with millisecond precision           |
| `TIMESTAMP_S`  |                                           | Naive timestamp with second precision                |
| `TIMESTAMPTZ`  | `TIMESTAMP WITH TIME ZONE`                | Time zone aware timestamp with microsecond precision |
| `TIMESTAMPTZ_NS` |                                         | Time zone aware timestamp with nanosecond precision  |

<DocCallout type="attention">
The nanosecond types `TIMESTAMP_NS` and `TIMESTAMPTZ_NS` are mapped onto the microsecond PostgreSQL type codes (`timestamp without time zone` and `timestamp with time zone`, respectively) over the binary (extended) wire protocol, so values sent that way are truncated to microsecond precision. The full nanosecond precision is preserved over the text (simple) protocol and on disk.
</DocCallout>

<SqlLogicTest id="sql/data_types/timestamp/example_001" />

<SqlLogicTest id="sql/data_types/timestamp/example_002" />

<SqlLogicTest id="sql/data_types/timestamp/example_003" />

<SqlLogicTest id="sql/data_types/timestamp/example_004" />

<SqlLogicTest id="sql/data_types/timestamp/example_005" />

<SqlLogicTest id="sql/data_types/timestamp/example_006" />

A `TIMESTAMPTZ_NS` retains nanosecond precision when rendered as text:

<SqlLogicTest id="sql/data_types/timestamp/example_009" />

SereneDB distinguishes timestamps `WITHOUT TIME ZONE` and `WITH TIME ZONE` (with `TIMESTAMP WITH TIME ZONE` at microsecond precision and `TIMESTAMPTZ_NS` at nanosecond precision).

Despite the name, a `TIMESTAMP WITH TIME ZONE` does not store time zone information. Instead, it only stores the `INT64` number of non-leap microseconds since the Unix epoch `1970-01-01 00:00:00+00`, and thus unambiguously identifies a point in absolute time, or [_instant_](../../sql/data_types/timestamp.md#instants). The reason for the labels _time zone aware_ and `WITH TIME ZONE` is that timestamp arithmetic, [_binning_](../../sql/data_types/timestamp.md#temporal-binning), and string formatting for this type are performed in a [configured time zone](../../sql/data_types/timestamp.md#time-zone-support), which defaults to the system time zone and is just `UTC+00:00` in the examples above.

The corresponding `TIMESTAMP WITHOUT TIME ZONE` stores the same `INT64`, but arithmetic, binning and string formatting follow the straightforward rules of Coordinated Universal Time (UTC) without offsets or time zones. Accordingly, `TIMESTAMP`s could be interpreted as UTC timestamps, but more commonly they are used to represent _local_ observations of time recorded in an unspecified time zone, and operations on these types can be interpreted as simply manipulating tuple fields following nominal temporal logic.
It is a common data cleaning problem to disambiguate such observations, which may also be stored in raw strings without time zone specification or UTC offsets, into unambiguous `TIMESTAMP WITH TIME ZONE` instants. One possible solution to this is to append UTC offsets to strings, followed by an explicit cast to `TIMESTAMP WITH TIME ZONE`. Alternatively, a `TIMESTAMP WITHOUT TIME ZONE` may be created first and then be combined with a time zone specification to obtain a time zone aware `TIMESTAMP WITH TIME ZONE`.

## Conversion between Strings and Naïve / Time Zone-Aware Timestamps

The conversion between strings _without_ UTC offsets or IANA time zone names and `WITHOUT TIME ZONE` types is unambiguous and straightforward. The conversion between strings _with_ UTC offsets or time zone names and `WITH TIME ZONE` types is also unambiguous. A time zone name is an IANA name, such as `Europe/Berlin`, or one of the abbreviations [`pg_timezone_abbrevs`](../../compatibility/system-table-compatibility.md) lists, such as `PDT`, `CEST` or `BST`, in any case. The session's `TimeZone` does not change what an abbreviation means: with `TimeZone` set to `Asia/Kolkata`, `IST` is still `+02:00`. An abbreviation stands for one UTC offset all year: `PDT` is `-07:00`, and `PST` is `-08:00` in July too. A few, such as `MSK`, stand for their time zone (`Europe/Moscow`) instead and take its offset at that moment, summer time included: `2005-07-01 10:30 MSK` is `+04:00`, as Moscow kept summer time until 2011. `AT TIME ZONE` and `timezone` take the same names; `SET TimeZone` takes IANA names and refuses the abbreviations.

When strings _without_ UTC offsets or time zone names are converted to a `WITH TIME ZONE` type, the string is interpreted in the configured time zone.
When strings with UTC offsets or time zone names are passed to a `WITHOUT TIME ZONE` type, the offsets or time zone names are ignored; a name must still be one a `TIMESTAMPTZ` accepts, written after the time with or without a space, and any other word is an error.

The time of a timestamp can be followed by `AM` or `PM`, as in `2024-01-02 02:30:00 PM`, and the timestamp by `BC` or `AD`, as in `2024-01-02 10:00:00 BC`, read as for [dates](../../sql/data_types/date.md) and [times](../../sql/data_types/time.md).

Finally, when `WITH TIME ZONE` and `WITHOUT TIME ZONE` types are converted to each other via explicit or implicit casts, the translation uses the configured time zone.

To use an alternative time zone, the `timezone` function may be used:

<SqlLogicTest id="sql/data_types/timestamp/example_007" />

Note that `TIMESTAMP`s are displayed without time zone specification in the results, following ISO 8601 rules for local times, while time-zone aware `TIMESTAMPTZ`s are displayed with the UTC offset of the configured time zone, which is `'Europe/Berlin'` in the example. The UTC offsets of `'America/Denver'` and `'Europe/Berlin'` at all involved instants are `-07:00` and `+01:00`, respectively.

## Special Values

Three special strings can be used to create timestamps:

| Input string | Description                                      |
| :----------- | :----------------------------------------------- |
| `epoch`      | 1970-01-01 00:00:00[+00] (Unix system time zero) |
| `infinity`   | Later than all other timestamps                  |
| `-infinity`  | Earlier than all other timestamps                |

The values `infinity` and `-infinity` are special cased and are displayed unchanged, whereas the value `epoch` is simply a notational shorthand that is converted to the corresponding timestamp value when read.

<SqlLogicTest id="sql/data_types/timestamp/example_008" />

## Functions

See [Date and time functions](../../reference/sql/functions/date-and-time.md).

## Time Zones

To understand time zones and the `WITH TIME ZONE` types, it helps to start with two concepts: _instants_ and _temporal binning_.

### Instants

An instant is a point in absolute time, usually given as a count of some time increment from a fixed point in time (called the _epoch_). This is similar to how positions on the earth's surface are given using latitude and longitude relative to the equator and the Greenwich Meridian. In SereneDB, the fixed point is the Unix epoch `1970-01-01 00:00:00+00:00`, and the increment is in seconds, milliseconds, microseconds, or nanoseconds, depending on the specific data type.

### Temporal Binning

Binning is a common practice with continuous data: A range of possible values is broken up into contiguous subsets and the binning operation maps actual values to the _bin_ they fall into. _Temporal binning_ is simply applying this practice to instants; for example, by binning instants into years, months and days.

<img src={useBaseUrl("/images/blog/timezones/tz-instants-light.svg")}
     alt="Time Zone Instants at the Epoch"
     width="600"
     className="lightmode-img"
     />
<img src={useBaseUrl("/images/blog/timezones/tz-instants-dark.svg")}
     alt="Time Zone Instants at the Epoch"
     width="600"
     className="darkmode-img"
     />

Temporal binning rules are complex, and generally come in two sets: _time zones_ and _calendars_.
For most tasks, the calendar will just be the widely used Gregorian calendar,
but time zones apply locale-specific rules and can vary widely.
For example, here is what binning for the `'America/Los_Angeles'` time zone looks like near the epoch:

<img src={useBaseUrl("/images/blog/timezones/tz-timezone-light.svg")}
     alt="Two Time Zones at the Epoch"
     width="600"
     className="lightmode-img"
     />
<img src={useBaseUrl("/images/blog/timezones/tz-timezone-dark.svg")}
     alt="Two Time Zones at the Epoch"
     width="600"
     className="darkmode-img"
     />

The most common temporal binning problem occurs when daylight saving time changes.
The example below contains a daylight saving time change where the "hour" bin is two hours long.
To distinguish the two hours, another range of bins containing the offset from UTC is needed:

<img src={useBaseUrl("/images/blog/timezones/tz-daylight-light.svg")}
     alt="Two Time Zones at a Daylight Savings Time transition"
     width="600"
     className="lightmode-img"
     />
<img src={useBaseUrl("/images/blog/timezones/tz-daylight-dark.svg")}
     alt="Two Time Zones at a Daylight Savings Time transition"
     width="600"
     className="darkmode-img"
     />

### Time Zone Support

The `TIMESTAMPTZ` type can be binned into calendar and clock bins. SereneDB implements the binning and arithmetic functions with its own time zone and calendar code, which follows the rules of the [International Components for Unicode](https://icu.unicode.org) and carries the [IANA time zone database](https://www.iana.org/time-zones) built in.

To set the time zone, use the `SET TimeZone` command:

<SqlLogicTest id="sql/data_types/timestamp/example_010" />

Time binning operations for `TIMESTAMPTZ` will then be implemented using the given time zone.

To list the time zones you can use, query the `pg_timezone_names()` table function, as [Time Zones](./timezones.md) shows.

## Calendar Support

SereneDB also supports non-Gregorian calendars using the `SET Calendar` command.

<SqlLogicTest id="sql/data_types/timestamp/example_012" />

Time binning operations for `TIMESTAMPTZ` will then be implemented using the given calendar.
In this example, the `era` part will now report the Japanese imperial era number.

A list of available calendars can be pulled from the `icu_calendar_names()` table function:

<SqlLogicTest id="sql/data_types/timestamp/example_013" />

## Settings

When the server starts, `TimeZone` is the zone the `TZ` environment variable names, otherwise the zone `/etc/localtime` points at, otherwise `UTC`, and `Calendar` is `gregorian`.
They can be queried from the `sdb_settings()` table function:

<SqlLogicTest id="sql/data_types/timestamp/example_014" />

<SqlLogicTest id="sql/data_types/timestamp/example_015" />

| name     | value     | description          | input_type |
| -------- | --------- | -------------------- | ---------- |
| Calendar | gregorian | The current calendar | VARCHAR    |

Tip: If you find that your binning operations are not behaving as you expect, check the `TimeZone` and `Calendar` values and adjust them if needed.
