---
title: Time
description: "The TIME, TIMETZ and TIME_NS types hold a time of day. Write times in ISO 8601 or with AM and PM, and give TIMETZ a UTC offset or a time zone name."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

The `TIME` and `TIMETZ` types specify the hour, minute, second, microsecond of a day.

| Name      | Aliases                  | Description                        |
| :-------- | :----------------------- | :--------------------------------- |
| `TIME`    | `TIME WITHOUT TIME ZONE` | Time of day                        |
| `TIMETZ`  | `TIME WITH TIME ZONE`    | Time of day, with time zone offset |
| `TIME_NS` |                          | Time of day, nanosecond precision  |

Instances can be created using the type names as a keyword, where the data must be formatted according to the ISO 8601 format (`hh:mm:ss[.zzzzzz[zzz]][+-TT[:tt]]`).

A time can be followed by `AM` or `PM` to read it on a 12-hour clock: `12:30 AM` is `00:30:00`, `02:30 PM` is `14:30:00`, and an hour past 12 with `AM` or `PM` is an error. A `TIME` ignores a time zone name after the time, with or without a space, such as `12:00:00 UTC` or `12:00:00UTC`, as a `TIMESTAMP` does; the name must be one a `TIMESTAMPTZ` accepts, and any other text after the time and its offset is an error. A `TIMETZ` written with a date, such as `2024-01-02 02:30:00+04`, keeps its time and offset as written. A `TIMETZ` written with a time zone name instead of an offset takes the offset the zone has at the date and time written, or now when no date is written: `10:30 PDT` is `10:30:00-07`, `2024-07-01 10:30 Europe/Berlin` is `10:30:00+02`. A zone name such as `Europe/Berlin` needs the date unless the zone has only ever had one offset, such as `Etc/GMT+5`; an abbreviation such as `PDT` or `MSK` does not. A `TIMETZ` with neither takes the session time zone's offset the same way.

<SqlLogicTest id="sql/data_types/time/example_001" />

<SqlLogicTest id="sql/data_types/time/example_002" />

<SqlLogicTest id="sql/data_types/time/example_003" />

<SqlLogicTest id="sql/data_types/time/example_004" />

<SqlLogicTest id="sql/data_types/time/example_005" />

`TIME_NS` values can also be read from Parquet when the type is [`TIME` with unit `NANOS`](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#time).

<DocCallout type="attention">
The `TIME` type should only be used in rare cases, where the date part of the timestamp can be disregarded.
Most applications should use the [`TIMESTAMP` types](../../sql/data_types/timestamp.md) to represent their timestamps.
</DocCallout>
