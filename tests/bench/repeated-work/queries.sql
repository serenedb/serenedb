-- Catalog task=table_sizes pr=5593
SELECT sum(pg_indexes_size('catalog_sizes' || repeat(' ', i % 1))), sum(pg_total_relation_size('catalog_sizes' || repeat(' ', i % 1))) FROM range(4096) r(i);
-- Bits task=varbit_shift pr=5603
SELECT sum(bit_count(bits << 5)), sum(bit_count(bits >> 11)) FROM scalars;
-- DistinctBits task=unique_varbit_shift pr=5603
SELECT sum(bit_count(v << 5)), sum(bit_count(v >> 11)) FROM flag_rows;
-- ShortBits task=short_varbit pr=5603
SELECT sum(bit_count(short_bits << 1)), sum(bit_count(short_bits >> 2)) FROM scalars;
-- CopyBits task=packed_input pr=5603 tx=rollback verify=bits
COPY bit_import FROM 'BENCH_HOME/bits.bin' (FORMAT binary);
-- IPv6 task=inet_host pr=5605
SELECT sum(length(host(ip6))) FROM scalars;
-- IPv4 task=inet_host pr=5605
SELECT sum(length(host(ip4))) FROM scalars;
-- Fixed task=to_char pr=5607
SELECT sum(length(to_char(f, 'FM999999.00000'))) FROM scalars;
-- Scientific task=to_char pr=5607
SELECT sum(length(to_char(f, '9.99EEEE'))) FROM scalars;
-- Numbers task=to_number pr=5607
SELECT sum(to_number(t, '999999.99')) FROM scalars;
-- VariantMissing task=nested_missing pr=5595
SELECT sum(v.a.b::BIGINT) FROM nested_values;
-- VariantAll task=nested_present pr=5595
SELECT sum(v.a.b::BIGINT) FROM nested_values WHERE id % 16 <> 0;
-- MapLookup task=map_brackets pr=5610
SELECT sum(m['b']) FROM nested_values;
-- MapElement task=element_at pr=5610
SELECT sum(element_at(m,'a')[1]) FROM nested_values;
-- MapMiss task=map_miss pr=5610
SELECT count(m['absent']), sum(len(element_at(m, 'absent'))) FROM nested_values;
-- ListDirect task=list_to_array pr=5613
SELECT sum((xs::BIGINT[128])[64]) FROM nested_values;
-- ListConvert task=list_to_array_other_type pr=5613
SELECT sum((xs::DOUBLE[128])[64]) FROM nested_values;
-- Arrow task=arrow_ipc pr=5613
SELECT sum(octet_length(ipc)) FROM to_arrow_ipc((SELECT xs, m FROM nested_values));
-- Disjoint task=spatial_union pr=5611
SELECT ST_NumGeometries(ST_Union_Agg(ST_Point(i, 0))) FROM range(511) r(i);
-- Repeated task=spatial_union_duplicates pr=5611
SELECT ST_NumGeometries(ST_Union_Agg(ST_Point(i % 4, 0))) FROM range(4096) r(i);
-- Distinct task=overlapping_distinct pr=5612
SELECT sum(n) FROM (SELECT count(DISTINCT i) OVER (ORDER BY i ROWS BETWEEN 48 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS n FROM range(16384) r(i)) t;
-- DistinctNarrow task=two_row_frames pr=5612
SELECT sum(n) FROM (SELECT count(DISTINCT i) OVER (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS n FROM range(16384) r(i)) t;
-- DistinctOrdered task=ordered_distinct pr=5612
SELECT sum(len(n)) FROM (SELECT list(DISTINCT i % 9 ORDER BY i % 9 DESC) OVER (ORDER BY i ROWS 8 PRECEDING) AS n FROM range(16384) r(i)) t;
-- CopyArrays task=text_input pr=5617 tx=rollback verify=arrays
COPY array_import FROM 'BENCH_HOME/arrays.txt' (FORMAT text);
-- CopyIPs task=binary_input pr=5617 tx=rollback verify=ips
COPY ip_import FROM 'BENCH_HOME/ips.bin' (FORMAT binary);
