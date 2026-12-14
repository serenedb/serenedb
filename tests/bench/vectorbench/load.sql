INSERT INTO items
SELECT id, emb::FLOAT[128]
FROM read_csv({{base}}, header = true, columns = {'id': 'BIGINT', 'emb': 'VARCHAR'});
