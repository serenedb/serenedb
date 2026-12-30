-- Q5602_point pr=5602 task=point
SELECT * FROM scan_probes WHERE id=42;

-- Q5602_lookup pr=5602 task=lookup check=ordered
SELECT * FROM scan_probes ORDER BY k, id LIMIT 8;

-- Q5600_ivf pr=5600 task=ivf
SET sdb_ann_force_exact = false;
SET sdb_ivf_search_nprobe = 1;
SET sdb_ann_rescore_width = 3;
SELECT id FROM scan_ivf_idx ORDER BY emb <-> list_transform(range(128), lambda j:sin(j))::FLOAT[128] LIMIT 10;
