-- Q5594_include pr=5594 task=include tx=rollback verify=include
CREATE INDEX scan_cover_idx ON scan_cover USING inverted (k) INCLUDE (id);

-- Q5594_wide pr=5594 task=wide_include tx=rollback verify=wide
CREATE INDEX wide_cover_idx ON wide_cover USING inverted (k) INCLUDE (id);

-- Q5596_alprd pr=5596 task=alprd tx=rollback verify=alprd
CREATE INDEX scan_alprd_idx ON scan_numbers USING inverted (
    (x + 1) included (compression='alprd'),
    (x + 2) included (compression='alprd'),
    (x + 3) included (compression='alprd'),
    (x + 4) included (compression='alprd'));

-- Q5598_hnsw pr=5598 task=hnsw tx=rollback verify=hnsw
CREATE INDEX scan_build_hnsw ON scan_build USING inverted (
    emb hnsw (metric='l2', quant='sq8', m=4, ef_construction=8), (id + 1) included());

-- Q5599_tq pr=5599 task=tq tx=rollback verify=tq
SET sdb_ivf_posting_size = 4096;
CREATE INDEX scan_build_tq ON scan_build USING inverted (
    emb ivf (metric='l2', quant='tq', nb_bits=4), (id + 1) included());
