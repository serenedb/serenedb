CREATE TABLE pc WITH (compaction_interval = 0) AS SELECT CASE WHEN s < 10 THEN t ELSE h END AS h10, CASE WHEN s < 30 THEN t ELSE h END AS h30, f FROM (SELECT (hash(i, 3) % 4000000)::BIGINT AS h, hash(i, 4) % 100 AS s, (hash(i, 5) % 10)::BIGINT AS t, (hash(i, 23) % 100000)::INTEGER AS f FROM range(6000000) r(i)) q;
VACUUM (FLUSH_TABLE) pc;
CREATE TABLE u WITH (compaction_interval = 0) AS SELECT (hash(i)::UBIGINT >> 2)::BIGINT AS r, (i % 1000)::INTEGER AS v FROM range(20000000) r(i);
VACUUM (FLUSH_TABLE) u;
