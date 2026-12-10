---
title: Time Zones
description: "Get the list of time zone names and abbreviations in SereneDB by querying the pg_timezone_names() table function, ordered by name."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `pg_timezone_names()` table function lists the time zone names you can use with `SET TimeZone`, with their abbreviations and UTC offsets:

<SqlLogicTest id="sql/data_types/timezones/example_001" />
