CREATE TABLE otel_samples WITH (compaction_interval = 0) AS
SELECT floor(i / 8)::INT AS short_series, floor(i / 4096)::INT AS long_series,
       TIMESTAMP '2026-01-01' + to_seconds(i * 15) AS ts,
       [7 * n, 2 * n, n]::DOUBLE[] AS buckets
FROM (SELECT i, 1 + i % 256 AS n FROM range(262144) r(i)) samples;
