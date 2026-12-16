---
redirect_from:
    - /docs/cookbook/sql_features/asof_join
    - /docs/cookbook/sql_features/timestamps
    - /docs/guides/sql_features/asof_join
    - /docs/preview/guides/sql_features/asof_join
    - /docs/stable/guides/sql_features/asof_join
    - /docs/preview/guides/sql_features/timestamps
    - /docs/stable/guides/sql_features/timestamps
title: Time series
description: "Match each row with the latest earlier value using ASOF JOIN, and avoid time zone and BETWEEN mistakes when filtering and binning timestamps."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<a id="what-is-an-asof-join"></a>

## AsOf joins

Two series of events rarely line up to the second. Clocks drift apart, and an effect often shows up a little after its cause, so an equality join on the timestamps finds few or no matches.

An AsOf join answers the most common question about such data: what was the value of something that changes over time at the moment of a given event? For each row on the left, it picks the one row on the right with the latest timestamp that is not after the left row's timestamp: the value _as of_ that moment, which gives the join its name. More generally, it gives SQL a kind of temporal matching that is awkward to write and slow to run with standard joins.

<a id="portfolio-example-dataset"></a>

### Example data

The examples on this page convert payments into US dollars. The table `rates` holds exchange rates, each valid from its timestamp `ts` until the next rate of the same currency:

| currency | ts | rate |
| :--- | :--- | ---: |
| EUR | 2024-03-01 09:00:00 | 1.08 |
| EUR | 2024-03-01 10:00:00 | 1.09 |
| EUR | 2024-03-01 11:00:00 | 1.10 |
| GBP | 2024-03-01 09:00:00 | 1.26 |
| GBP | 2024-03-01 10:00:00 | 1.27 |
| GBP | 2024-03-01 11:00:00 | 1.25 |
| JPY | 2024-03-01 09:00:00 | 0.0067 |
| JPY | 2024-03-01 10:00:00 | 0.0068 |
| JPY | 2024-03-01 11:00:00 | 0.0066 |

The table `payments` holds the payments, each made at its timestamp `ts`. Some were made before the first rate of their currency, and the table has a currency, `CHF`, that `rates` doesn't have:

| currency | ts | amount |
| :--- | :--- | ---: |
| EUR | 2024-03-01 08:45:00 | 200 |
| EUR | 2024-03-01 09:30:00 | 150 |
| EUR | 2024-03-01 10:15:00 | 400 |
| GBP | 2024-03-01 08:50:00 | 80 |
| GBP | 2024-03-01 09:40:00 | 120 |
| GBP | 2024-03-01 10:20:00 | 60 |
| CHF | 2024-03-01 08:55:00 | 90 |
| CHF | 2024-03-01 09:35:00 | 300 |
| CHF | 2024-03-01 10:25:00 | 50 |

With the two tables saved as CSV files, load them with:

<SqlLogicTest id="analytics/time-series/example_001" />

### Inner AsOf joins

`ASOF JOIN` takes the equality conditions that pair the rows, here the currency, and one inequality on the timestamps. For each payment it finds the latest rate of its currency set at or before the payment, and the query multiplies the two:

<SqlLogicTest id="analytics/time-series/example_002" />

Each payment that found a rate gets the rate that was valid when it was made. A payment with no rate leaves the result: the `CHF` payments, whose currency has no rates, and the payments made before the first rate of their currency.

### Outer AsOf joins

An AsOf join finds at most one row on the right for each row on the left, so the left table never gets more rows from it. It can get fewer, when some rows have no match. To keep every row of the left table, use `ASOF LEFT JOIN`:

<SqlLogicTest id="analytics/time-series/example_003" />

A payment without a rate stays in the result, with `NULL` in the columns from `rates`, so its `amount_usd` is `NULL`.

### AsOf joins with the `USING` keyword

When the columns to match have the same names in both tables, `USING` lists them instead of an `ON` condition. An AsOf join accepts `USING` with two rules:

* the last column in the list is the one compared by the inequality, and every column before it is compared for equality;
* the inequality is `>=`: the left row's value must be at or after the right row's.

The inner join above, written with `USING`:

<SqlLogicTest id="analytics/time-series/example_004" />

<a id="clarification-on-column-selection-with-using-in-asof-joins"></a>

#### Column selection with `USING`

A join with `USING` returns each listed column once. With `SELECT *`:

<SqlLogicTest id="analytics/time-series/example_005" />

The result has the columns `currency`, `ts`, `amount` and `rate`. The single `currency` and `ts` columns hold the values of the left table, `payments`.

For `currency` that loses nothing, since both tables hold the same value. The two `ts` values differ, though: the AsOf join matched each payment with an earlier rate, and the rate's own timestamp is gone from the result. To see both timestamps, name the columns of both tables instead of using `*`:

<SqlLogicTest id="analytics/time-series/example_006" />

Each row then shows when the payment was made and since when its rate was valid.

<a id="timestamp-with-time-zone-promotion-casts"></a>

## Dates compared with time zone timestamps

A filter that compares a `TIMESTAMPTZ` column with a date can return different rows depending on the session's time zone. The table below holds one row per hour of a day, and the query counts the rows up to the date `2025-08-30`:

<SqlLogicTest id="analytics/time-series/timestamps_001" />

In another time zone, the same query counts other rows:

<SqlLogicTest id="analytics/time-series/timestamps_002" />

And in a third one, none at all:

<SqlLogicTest id="analytics/time-series/timestamps_003" />

To compare a `DATE` with a `TIMESTAMPTZ`, SQL turns the date into a `TIMESTAMPTZ` at midnight _in the session's time zone_, so the point in time the filter stops at moves with the `timezone` setting.

Store temporal data as plain `TIMESTAMP` unless the session's time zone matters for showing the values or for binning them. A plain `TIMESTAMP` doesn't change with the time zone, so it avoids surprises like this one, and arithmetic on it is usually faster.

## Time zone performance

SereneDB's time zones follow the rules of the _International Components for Unicode_ (ICU). SereneDB carries the IANA time zone database, and its rules for daylight saving time hold for dates after 2037 as well.

Binning and arithmetic in a time zone, such as `date_trunc`, `date_part`, `strftime`, `time_bucket`, the casts, `AT TIME ZONE`, interval arithmetic and `date_diff`, are fastest for values from 1900 to 2299. A value outside that range, or on a day with several time zone transitions, takes longer.

When a query needs the same bins over and over, a calendar table of the timestamps it models still pays off. An application that models hourly electricity supply and demand until 2100 can build one like this:

<SqlLogicTest id="analytics/time-series/timestamps_004" />

Join the resulting table, about 700,000 rows, with any timestamp column to get its bins in one step. To get the bins of a time zone, build the table from `TIMESTAMPTZ` values in place of `TIMESTAMP`: under `SET TimeZone = 'America/New_York'`, the first row is then midnight in New York, `2025-01-01 00:00:00-05` for a calendar that starts on 1 January 2025, with hour 0. The casts to `SMALLINT` and `TINYINT` are optional: `date_part` returns a `BIGINT` for every part, so the casts only make the table smaller.

Given a list of parts, `date_part` returns them all from one call, and `unnest` spreads them into columns, as in the example. On large inputs, one `date_part` call per part runs faster than the list form.

The bounds of the calendar are dates cast to `TIMESTAMP`, which gives midnight of each date, as in the previous section, so the calendar covers whole days of the model.

## Half-open intervals

`BETWEEN` is another trap in temporal queries. Time ranges are almost always [half-open](https://www.cs.arizona.edu/~rts/tdbbook.pdf): they include their start and exclude their end, so neighbouring ranges don't overlap. `BETWEEN` includes both ends:

<SqlLogicTest id="analytics/time-series/timestamps_005" />

The timestamp at midnight of the 31st falls within `BETWEEN` the 30th and the 31st, and so it would be counted in two neighbouring days. Write the bounds as explicit comparisons, `>=` for the start and `<` for the end, instead of `BETWEEN`.

[Analytical SQL](./analytical-sql.md#window-functions) computes running totals and moving averages over such periods with window functions.
