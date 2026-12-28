CREATE INDEX items_vec ON items USING inverted(emb hnsw (metric = 'l2', quant = 'usq8', m = 16, ef_construction = 128));
