SELECT COUNT(*) FROM hits WHERE RegionID = 9999 AND URL LIKE '%shop%';
SELECT COUNT(*) FROM hits WHERE regexp_matches(URL, 'g[o]+gle\.ru');
SELECT COUNT(*), MIN(URL) FROM hits WHERE URL LIKE '%google%' AND EventTime >= '2013-07-10 00:00:00' AND EventTime < '2013-07-12 00:00:00';
