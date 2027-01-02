SELECT URL, EventTime FROM hits WHERE URL LIKE '%zzqx%' ORDER BY EventTime LIMIT 10;
SELECT WatchID, UserID FROM hits WHERE SearchPhrase <> '' ORDER BY WatchID LIMIT 10;
SELECT ClientIP, COUNT(*), SUM(ResolutionWidth) FROM hits GROUP BY ClientIP LIMIT 100;
SELECT EventTime, URL FROM hits WHERE RegionID = 229 ORDER BY EventTime DESC LIMIT 100;
SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase ORDER BY UserID LIMIT 10;
SELECT WatchID, URL FROM hits ORDER BY WatchID LIMIT 10;
