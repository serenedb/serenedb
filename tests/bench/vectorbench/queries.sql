-- knn10/ef32 k=10
SET sdb_ann_force_exact = off;
SET sdb_hnsw_ef_search = 32;
SELECT id FROM items ORDER BY emb <-> {{q}} LIMIT 10;

-- knn10/ef128 k=10
SET sdb_ann_force_exact = off;
SET sdb_hnsw_ef_search = 128;
SELECT id FROM items ORDER BY emb <-> {{q}} LIMIT 10;

-- knn100/ef256 k=100
SET sdb_ann_force_exact = off;
SET sdb_hnsw_ef_search = 256;
SELECT id FROM items ORDER BY emb <-> {{q}} LIMIT 100;

-- exact10 k=10 queries=50
SET sdb_ann_force_exact = on;
SELECT id FROM items ORDER BY emb <-> {{q}} LIMIT 10;
