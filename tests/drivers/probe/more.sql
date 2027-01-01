SELECT EventDate, count(*) AS c FROM hits WHERE extract(minute FROM EventTime) = 5 GROUP BY EventDate ORDER BY c DESC, EventDate LIMIT 10;
SELECT count(*) FROM (SELECT DISTINCT RegionID FROM hits WHERE extract(minute FROM EventTime) = 5 AND IsRefresh = 0) q;
SELECT SearchPhrase, count(*) AS c FROM hits WHERE extract(minute FROM EventTime) = 5 AND IsRefresh = 0 GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 10;
SELECT count(*) FROM (SELECT DISTINCT RegionID FROM hits WHERE extract(minute FROM EventTime) = 5) q;
SELECT UserID, count(*) AS c FROM hits WHERE extract(minute FROM EventTime) = 5 GROUP BY UserID ORDER BY c DESC, UserID LIMIT 10;
SELECT COUNT(DISTINCT SearchPhrase) FROM hits WHERE extract(minute FROM EventTime) = 5 AND IsRefresh = 0;
