SELECT MIN(Referer), MAX(Referer) FROM hits;
SELECT COUNT(*), MAX(m) FROM (SELECT CounterID, MIN(Referer) AS m FROM hits GROUP BY CounterID) t;
SELECT COUNT(*), MAX(a), MIN(b) FROM (SELECT RegionID, MIN(URL) AS a, MAX(URL) AS b FROM hits GROUP BY RegionID) t;
SELECT COUNT(*), MAX(m) FROM (SELECT UserID, MIN(URL) AS m FROM hits GROUP BY UserID) t;
SELECT COUNT(*), MAX(m) FROM (SELECT UserID % 5000 AS k, MIN(MobilePhoneModel) AS m FROM hits WHERE MobilePhoneModel <> '' GROUP BY k) t;
