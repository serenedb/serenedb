SELECT count(*), max(length(lower(URL))) FROM (SELECT URL, count(*) AS c FROM hits GROUP BY URL) x;
SELECT count(*), bit_xor(hash(URL)) FROM (SELECT URL, count(*) AS c FROM hits GROUP BY URL) x;
SELECT max(URL), min(URL) FROM (SELECT URL, count(*) AS c FROM hits GROUP BY URL HAVING count(*) < 100) x;
SELECT count(*), max(u) FROM (SELECT URL, count(DISTINCT UserID) AS u FROM hits GROUP BY URL) x;
SELECT count(*), max(length(lower(URL))) FROM (SELECT UserID, URL, count(*) AS c FROM hits GROUP BY UserID, URL) x;
SELECT count(*), max(length(lower(b.URL))) FROM hits a JOIN (SELECT WatchID, URL FROM hits WHERE UserID % 4 = 0) b ON a.WatchID = b.WatchID;
