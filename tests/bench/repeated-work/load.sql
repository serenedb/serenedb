SET threads = 1;
CREATE TABLE scalars (id BIGINT, bits VARBIT, short_bits VARBIT, ip6 INET, ip4 INET, f DOUBLE, t TEXT) WITH (compaction_interval = 0);
INSERT INTO scalars
SELECT i, (repeat('01001111', 8) || CASE WHEN i % 2 = 0 THEN '0' ELSE '001' END)::varbit,
       CASE WHEN i % 2 = 0 THEN '101'::varbit ELSE '00101'::varbit END,
       '2001:db8:0:1:0:2:0:0'::inet + i, '192.168.0.0'::inet + i, (i - 32768)::DOUBLE / 7, (i::TEXT || '.45')
FROM range(65536) t(i);
CREATE TABLE nested_values (id BIGINT, m MAP(TEXT, BIGINT), v VARIANT, xs BIGINT[]) WITH (compaction_interval = 0);
INSERT INTO nested_values
SELECT i, MAP {'a': i, 'b': i + 1, 'c': i + 2},
       CASE WHEN i % 16 = 0 THEN {'d': i}::VARIANT ELSE {'a': {'b': i}, 'd': repeat('x', 512)}::VARIANT END,
       range(i, i + 128)
FROM range(16384) r(i);
CREATE TABLE array_import (v FLOAT[128]) WITH (compaction_interval = 0);
CREATE TABLE bit_import (v VARBIT) WITH (compaction_interval = 0);
CREATE TABLE ip_import (v INET[]) WITH (compaction_interval = 0);
COPY (SELECT '[' || repeat('1,',127) || (i % 7)::TEXT || ']' FROM range(8192) r(i)) TO 'BENCH_HOME/arrays.txt' (FORMAT text);
COPY (SELECT bits FROM scalars) TO 'BENCH_HOME/bits.bin' (FORMAT binary);
COPY (SELECT [ip4, ip6] FROM scalars) TO 'BENCH_HOME/ips.bin' (FORMAT binary);
CREATE TABLE catalog_sizes (id INT, x INT) WITH (compaction_interval = 0);
CREATE INDEX catalog_idx_0 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_1 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_2 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_3 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_4 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_5 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_6 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_7 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_8 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_9 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_10 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_11 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_12 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_13 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_14 ON catalog_sizes USING inverted (x);
CREATE INDEX catalog_idx_15 ON catalog_sizes USING inverted (x);
VACUUM (FLUSH_TABLE) scalars;
VACUUM (FLUSH_TABLE) nested_values;
CREATE TABLE flag_rows (v VARBIT USING COMPRESSION uncompressed) WITH (compaction_interval = 0);
INSERT INTO flag_rows
SELECT (repeat('01001111', 6) || lpad(to_base(i, 2), 16, '0') ||
        CASE WHEN i % 2 = 0 THEN '0' ELSE '001' END)::VARBIT
FROM range(65536) t(i);
VACUUM (FLUSH_TABLE) flag_rows;
