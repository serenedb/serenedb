SELECT UserID, COUNT(*) FROM hits GROUP BY UserID LIMIT 10;
SELECT ClientIP, COUNT(*), SUM(ResolutionWidth) FROM hits GROUP BY ClientIP LIMIT 100;
SELECT RegionID, COUNT(*), AVG(ResolutionWidth) FROM hits GROUP BY RegionID LIMIT 10;
SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase ORDER BY UserID LIMIT 10;
