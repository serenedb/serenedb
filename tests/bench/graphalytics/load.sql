INSERT INTO vertex SELECT id FROM read_parquet({{vertices}}) ORDER BY id;

INSERT INTO edge
SELECT src, dst, weight
FROM (
    SELECT src, dst, weight FROM read_parquet({{edges}})
    UNION ALL
    SELECT dst, src, weight FROM read_parquet({{edges}}) WHERE NOT {{directed}}
)
ORDER BY src, dst;
