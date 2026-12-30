-- Q5614_partition_plan pr=5614 task=partition_plan
SELECT count(*), sum(record_count)
FROM iceberg_scan_plan('BENCH_HOME/iceberg.metadata.json', row_filter = 'p > 11 AND p < 15');

-- Q5614_files pr=5614 task=files
SELECT count(*), sum(id)
FROM iceberg_scan('BENCH_HOME/iceberg.metadata.json')
WHERE p > 11 AND p < 15;

-- Q5619_nan_deletes pr=5619 task=nan_deletes
SELECT count(*), sum(id)
FROM iceberg_scan('BENCH_HOME/iceberg.metadata.json')
WHERE p = 'NaN'::DOUBLE;
