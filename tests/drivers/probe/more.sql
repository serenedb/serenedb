SELECT MIN(Referer), MAX(Referer) FROM hits;
SELECT COUNT(*), MAX(m) FROM (SELECT CounterID, MIN(Referer) AS m FROM hits GROUP BY CounterID) t;
SELECT COUNT(*), MAX(a), MIN(b) FROM (SELECT RegionID, MIN(URL) AS a, MAX(URL) AS b FROM hits GROUP BY RegionID) t;
SELECT COUNT(*), MAX(m) FROM (SELECT UserID, MIN(URL) AS m FROM hits GROUP BY UserID) t;
