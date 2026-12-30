SET memory_limit='4GB';
SET threads=6;
DROP TABLE IF EXISTS pc;
CREATE TABLE pc (kr BIGINT, h10 BIGINT, h30 BIGINT, h48 BIGINT, h60 BIGINT, kz BIGINT, kt TEXT, kw TEXT, kc BIGINT, m1 INT, m3 INT, nn INT, cl INT, f INT, v1 INT, v2 INT, v3 BIGINT, v4 INT, v5 DOUBLE, v7 TEXT) WITH (compaction_interval=0);
INSERT INTO pc SELECT h, CASE WHEN s < 10 THEN t ELSE h END, CASE WHEN s < 30 THEN t ELSE h END, CASE WHEN s < 48 THEN t ELSE h END, CASE WHEN s < 60 THEN t ELSE h END, floor(exp(ln(4000000) * (hash(i, 21) % 1000003) / 1000003))::bigint, 'user number ' || h, md5(h::text) || md5((h + 1)::text) || md5((h + 2)::text) || md5((h + 3)::text) || md5((h + 4)::text), hash(i // 3) >> 1, (h % 100000)::int, (h % 300000)::int, CASE WHEN s < 20 THEN NULL ELSE h::int END, (i // 100000)::int, (hash(i, 22) % 100000)::int, (i % 1000)::int, (hash(i, 23) % 77)::int, i, (hash(i, 24) % 10000)::int, (hash(i, 25) % 10000) / 8, 'v' || (hash(i, 26) % 3000) FROM (SELECT i, (hash(i, 3) % 4000000)::bigint h, hash(i, 4) % 100 s, (hash(i, 5) % 10)::bigint t FROM range(6000000) x(i)) y;
VACUUM (FLUSH_TABLE) pc;
