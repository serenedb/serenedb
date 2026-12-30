SET threads = 1;

CREATE TABLE scan_probes (id INT PRIMARY KEY, k INT, c0 TEXT, c1 TEXT, c2 TEXT, c3 TEXT, c4 TEXT, c5 TEXT, c6 TEXT, c7 TEXT, c8 TEXT, c9 TEXT, c10 TEXT, c11 TEXT, c12 TEXT, c13 TEXT, c14 TEXT, c15 TEXT, c16 TEXT, c17 TEXT, c18 TEXT, c19 TEXT, c20 TEXT, c21 TEXT, c22 TEXT, c23 TEXT, c24 TEXT, c25 TEXT, c26 TEXT, c27 TEXT, c28 TEXT, c29 TEXT, c30 TEXT, c31 TEXT) WITH (compaction_interval = 0);
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(0, 1024) t(i);
VACUUM (FLUSH_TABLE) scan_probes;
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(1024, 2048) t(i);
VACUUM (FLUSH_TABLE) scan_probes;
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(2048, 3072) t(i);
VACUUM (FLUSH_TABLE) scan_probes;
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(3072, 4096) t(i);
VACUUM (FLUSH_TABLE) scan_probes;
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(4096, 5120) t(i);
VACUUM (FLUSH_TABLE) scan_probes;
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(5120, 6144) t(i);
VACUUM (FLUSH_TABLE) scan_probes;
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(6144, 7168) t(i);
VACUUM (FLUSH_TABLE) scan_probes;
INSERT INTO scan_probes SELECT i, i%1024, 'c0-payload-long-' || i, 'c1-payload-long-' || i, 'c2-payload-long-' || i, 'c3-payload-long-' || i, 'c4-payload-long-' || i, 'c5-payload-long-' || i, 'c6-payload-long-' || i, 'c7-payload-long-' || i, 'c8-payload-long-' || i, 'c9-payload-long-' || i, 'c10-payload-long-' || i, 'c11-payload-long-' || i, 'c12-payload-long-' || i, 'c13-payload-long-' || i, 'c14-payload-long-' || i, 'c15-payload-long-' || i, 'c16-payload-long-' || i, 'c17-payload-long-' || i, 'c18-payload-long-' || i, 'c19-payload-long-' || i, 'c20-payload-long-' || i, 'c21-payload-long-' || i, 'c22-payload-long-' || i, 'c23-payload-long-' || i, 'c24-payload-long-' || i, 'c25-payload-long-' || i, 'c26-payload-long-' || i, 'c27-payload-long-' || i, 'c28-payload-long-' || i, 'c29-payload-long-' || i, 'c30-payload-long-' || i, 'c31-payload-long-' || i FROM range(7168, 8192) t(i);
VACUUM (FLUSH_TABLE) scan_probes;

CREATE TABLE scan_cover (id INTEGER, k INTEGER, payload TEXT USING COMPRESSION uncompressed)
    WITH (compaction_interval = 0);
INSERT INTO scan_cover SELECT i, i%64, repeat('some payload ', 32) || i FROM range(4096) t(i);
VACUUM (FLUSH_TABLE) scan_cover;
INSERT INTO scan_cover SELECT i, i%64, repeat('some payload ', 32) || i FROM range(4096,8192) t(i);
VACUUM (FLUSH_TABLE) scan_cover;

CREATE TABLE wide_cover (id INTEGER, k INTEGER, payload TEXT USING COMPRESSION uncompressed)
    WITH (compaction_interval = 0);
INSERT INTO wide_cover SELECT i, i % 256, repeat('some payload ', 96) || i FROM range(32768) t(i);
VACUUM (FLUSH_TABLE) wide_cover;

CREATE TABLE scan_numbers (x DOUBLE USING COMPRESSION uncompressed)
    WITH (compaction_interval = 0);
INSERT INTO scan_numbers SELECT CASE WHEN i % 256 = 1 THEN -1.0 ELSE ((i*1193)%131071)::DOUBLE / 524288 END
    FROM range(131072) t(i);
VACUUM (FLUSH_TABLE) scan_numbers;

CREATE TABLE scan_build (id INTEGER, emb FLOAT[128] USING COMPRESSION uncompressed)
    WITH (compaction_interval = 0);
INSERT INTO scan_build SELECT i, list_transform(range(128), lambda j:sin(i*0.1+j))::FLOAT[128]
    FROM range(4096) t(i);
VACUUM (FLUSH_TABLE) scan_build;

CREATE TABLE scan_ivf (id INTEGER, emb FLOAT[128] USING COMPRESSION uncompressed)
    WITH (compaction_interval = 0);
CREATE INDEX scan_ivf_idx ON scan_ivf USING inverted (id, emb ivf (metric='l2', quant='pq', pq_m=32));
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 0 AND 511;
VACUUM (FLUSH_TABLE) scan_ivf;
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 512 AND 1023;
VACUUM (FLUSH_TABLE) scan_ivf;
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 1024 AND 1535;
VACUUM (FLUSH_TABLE) scan_ivf;
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 1536 AND 2047;
VACUUM (FLUSH_TABLE) scan_ivf;
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 2048 AND 2559;
VACUUM (FLUSH_TABLE) scan_ivf;
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 2560 AND 3071;
VACUUM (FLUSH_TABLE) scan_ivf;
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 3072 AND 3583;
VACUUM (FLUSH_TABLE) scan_ivf;
INSERT INTO scan_ivf SELECT * FROM scan_build WHERE id BETWEEN 3584 AND 4095;
VACUUM (FLUSH_TABLE) scan_ivf;
