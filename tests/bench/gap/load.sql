INSERT INTO vertex SELECT id FROM read_parquet({{vertices}}) ORDER BY id;

INSERT INTO kron
SELECT src, dst, weight
FROM (
    SELECT src, dst, weight FROM read_parquet({{kron}})
    UNION ALL
    SELECT dst, src, weight FROM read_parquet({{kron}})
)
ORDER BY src, dst;

INSERT INTO urand
SELECT src, dst, weight
FROM (
    SELECT src, dst, weight FROM read_parquet({{urand}})
    UNION ALL
    SELECT dst, src, weight FROM read_parquet({{urand}})
)
ORDER BY src, dst;

INSERT INTO params SELECT graph, source FROM read_parquet({{params}});
