COPY (SELECT v AS id FROM range(1 << {{scale}}) AS t(v)) TO 'vertices.parquet' (FORMAT parquet);

CREATE TABLE perm AS
SELECT v, row_number() OVER (ORDER BY hash(v * 64 + 1), v) - 1 AS p
FROM range(1 << {{scale}}) AS t(v);

CREATE TABLE kron AS
SELECT e,
       CAST(sum(CASE WHEN r >= 0.76 THEN 1 << l ELSE 0 END) AS BIGINT) AS src,
       CAST(sum(CASE WHEN (r >= 0.57 AND r < 0.76) OR r >= 0.95 THEN 1 << l ELSE 0 END) AS BIGINT) AS dst
FROM (
    SELECT e, l, hash(e * 64 + l) / 18446744073709551616.0 AS r
    FROM range(16 << {{scale}}) AS a(e), range({{scale}}) AS b(l)
)
GROUP BY e;

COPY (
    SELECT a AS src, b AS dst, CAST(1 + hash(a, b) % 255 AS DOUBLE) AS weight
    FROM (
        SELECT DISTINCT least(ps.p, pd.p) AS a, greatest(ps.p, pd.p) AS b
        FROM kron AS k
        JOIN perm AS ps ON ps.v = k.src
        JOIN perm AS pd ON pd.v = k.dst
        WHERE ps.p <> pd.p
    )
    ORDER BY src, dst
) TO 'kron.parquet' (FORMAT parquet);

COPY (
    SELECT a AS src, b AS dst, CAST(1 + hash(a, b) % 255 AS DOUBLE) AS weight
    FROM (
        SELECT DISTINCT least(src, dst) AS a, greatest(src, dst) AS b
        FROM (
            SELECT CAST(hash(e * 64 + 40) % (1 << {{scale}}) AS BIGINT) AS src,
                   CAST(hash(e * 64 + 41) % (1 << {{scale}}) AS BIGINT) AS dst
            FROM range(16 << {{scale}}) AS t(e)
        )
        WHERE src <> dst
    )
    ORDER BY src, dst
) TO 'urand.parquet' (FORMAT parquet);

COPY (
    SELECT graph, min_by(v, (hash(v * 64 + 7), v)) AS source
    FROM (
        SELECT 'kron' AS graph, src AS v FROM 'kron.parquet'
        UNION ALL
        SELECT 'urand', src FROM 'urand.parquet'
    )
    GROUP BY graph
    ORDER BY graph
) TO 'params.parquet' (FORMAT parquet);
