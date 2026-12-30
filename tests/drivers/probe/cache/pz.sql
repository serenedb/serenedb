SET memory_limit='4GB';
SET threads=6;
DROP TABLE IF EXISTS pz;
CREATE TABLE pz (a60 BIGINT, a75 BIGINT, a90 BIGINT, b75 BIGINT, b90 BIGINT, c75 BIGINT, t75 TEXT, t90 TEXT, f INT, v1 INT, v2 INT, v3 BIGINT) WITH (compaction_interval=0);
INSERT INTO pz SELECT CASE WHEN s < 60 THEN k ELSE h END, CASE WHEN s < 75 THEN k ELSE h END, CASE WHEN s < 90 THEN k ELSE h END, CASE WHEN s < 75 THEN k % 100 ELSE h END, CASE WHEN s < 90 THEN k % 100 ELSE h END, CASE WHEN s < 75 THEN hash(k * 100 + i % 10) >> 1 ELSE h END, 'user number ' || CASE WHEN s < 75 THEN k ELSE h END, 'user number ' || CASE WHEN s < 90 THEN k ELSE h END, (hash(i, 22) % 100)::int, (i % 1000)::int, (hash(i, 23) % 77)::int, i FROM (SELECT i, (hash(i, 3) % 4000000)::bigint h, hash(i, 4) % 100 s, (hash(i, 5) % 1000)::bigint k FROM range(6000000) x(i)) y;
VACUUM (FLUSH_TABLE) pz;
