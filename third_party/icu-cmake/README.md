# Unicode data

The tables behind `iresearch/utils/icu`: the order of strings in every language, time zones, calendars, the properties of characters and where words and sentences end. The scripts in `scripts/icu/` generate them from the data of the Unicode Consortium. They are committed because that takes downloads, at the paths the code includes them by, so `iresearch/utils/icu/datetime/tz_data.cpp` below is a file of this directory.

## Updating the Time Zone Data

The time zone data lives in `iresearch/utils/icu/datetime/tz_data.cpp` and is generated from the Unicode
Consortium time zone dataset, which is the Unicode redistribution of the IANA time zone database.
The IANA data changes a few times a year; you can follow the updates by subscribing to
`tz-announce@iana.org`, and the corresponding Unicode drops by following the `unicode-org/icu-data`
project on GitHub.

To update to a new release, run `scripts/icu/update_tz_data.py` with the IANA version (the year followed by
a sequential lowercase letter, e.g. `2026c`). It rewrites `iresearch/utils/icu/datetime/tz_data.cpp` and
reports how the new data differs from the release that is currently checked in:

```sh
$ python3 scripts/icu/update_tz_data.py 2026c
```

```
time zone data: 2026b -> 2026c
  zones: 639 -> 639

changed (5):
  Africa/Casablanca                  from 2026-09-20 01:00:00 UTC, now +00:00
  Africa/El_Aaiun                    from 2026-09-20 01:00:00 UTC, now +00:00
  America/Edmonton                   from 2008-03-09 09:00:00 UTC, now -06:00 dst (recurring rule changed)
  ...
```

Pass `--dry-run` to see the report without writing anything, and `--from <version>` to compare
against a release other than the one checked in. Either version can also be a path to a local
`zoneinfo64.txt`, in which case `windowsZones.txt` is read from beside it. Like the other
generators it needs a C compiler and records a stamp that `--check` compares
(`scripts/icu/README.md`).

### Testing the Data

Add a test to the end of `tests/sqllogic/any/duck/timezone/test_icu_timezone.test` for one of the zones the
report listed as changed. This is what the report is for: the IANA release notes describe the
change in terms of countries and laws, and the report says which of the zones carried here
moved and on which date, which is what the test has to be written against.

A test sets the `timezone` to a zone that changed and checks the offset on a date after the
change. For example, in early 2026 the Canadian province of British Columbia moved to permanent
daylight savings time, so we pick a date well after the usual transition:

```sql
# 2026b
# British Columbia moved to permanent -07 on 2026-03-09.
statement ok
set timezone='America/Vancouver';

query I
select '2026-11-10'::timestamptz
----
2026-11-10 00:00:00-07
```

To be extra careful, run the test before updating to make sure it actually changes.
Occasionally, a new zone is introduced, in which case you can only check post-change.

Then rebuild and run the time zone tests:

```sh
$ ninja -C build serenedb
$ scripts/ci/test.py --build-dir build --suite sqllogic --test 'sqllogic:*:sdb/duck/any/timezone/*'
```

## Updating the Collation Data

The collation data lives in `iresearch/utils/icu/collation/data.cpp` and is generated from the
CLDR and Unicode data. Updating it changes the order of existing strings, so it is a deliberate
step rather than something to do on every release: `scripts/icu/README.md` describes when to take it,
how to review what the new data changed, and how to regenerate the ordering tests that record it.

## Testing

The collation and time zone tests live in `tests/sqllogic/any/duck/collate` and
`tests/sqllogic/any/duck/timezone`:

```sh
$ scripts/ci/test.py --build-dir build --suite sqllogic --test 'sqllogic:*:sdb/duck/any/collate/*' \
    --test 'sqllogic:*:sdb/duck/any/timezone/*'
```

`test_icu_calendar_*.test` cover the calendar systems one by one, including the boundaries of
their eras and their leap months and days.
