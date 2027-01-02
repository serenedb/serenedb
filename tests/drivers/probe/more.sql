SELECT ClientIP, COUNT(*), SUM(ResolutionWidth) FROM hits GROUP BY ClientIP LIMIT 100;
