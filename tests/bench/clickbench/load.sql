INSERT INTO hits
SELECT * REPLACE (
    make_date("EventDate") AS "EventDate",
    make_timestamp_ms("EventTime" * 1000) AS "EventTime",
    make_timestamp_ms("ClientEventTime" * 1000) AS "ClientEventTime",
    make_timestamp_ms("LocalEventTime" * 1000) AS "LocalEventTime")
FROM read_parquet({{files}}, binary_as_string = true);
