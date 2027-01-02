SELECT count(*) FROM hits WHERE "UserID" IN (435090932899640449, 1, 2, 3, 4) AND "URL" LIKE '%google%'
SELECT count(*) FROM hits WHERE SearchPhrase <> '' AND Title LIKE '%Google%'
SELECT COUNT(*) FROM hits WHERE UserID % 14 = 5 AND URL LIKE '%google%'
SELECT COUNT(*) FROM hits WHERE UserID % 5 = 3 AND URL LIKE '%google%'
SELECT count(*) FROM hits WHERE "CounterID" % 2 = 0 AND "URL" LIKE '%google%'
SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%' AND Title LIKE '%a%b%'
SELECT count(*) FROM hits WHERE sha256("URL") < '05' AND right("Title", 3) = 'com'
SELECT count(*) FROM hits h JOIN (SELECT DISTINCT "RegionID" FROM hits WHERE "RegionID" < 100) r USING ("RegionID") WHERE h."URL" LIKE '%google%' AND h."SearchPhrase" <> ''
SELECT count(*) FROM hits WHERE lower("URL") LIKE '%google%' AND bit_count("UserID") > 40
SELECT count(*) FROM hits WHERE "RegionID" > 0 AND "Title" LIKE '%Google%' AND "SearchEngineID" < 200
SELECT count(*) FROM hits WHERE "RegionID" IN (229, 2, 47, 213, 158, 43, 1, 3, 4, 5, 6, 7, 8) AND "URL" LIKE '%google%'
SELECT count(*) FROM hits WHERE "SearchPhrase" LIKE '%google%' AND lower("URL") = 'http://google.com'
SELECT count(*) FROM hits WHERE "SearchPhrase" LIKE '%google%' AND substr("URL", 8, 3) = 'www'
SELECT count(*) FROM hits WHERE substr("Title", 3, 3) = 'abc' AND length("Referer") > 100
