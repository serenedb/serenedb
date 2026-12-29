-- kron/bfs
WITH RECURSIVE bfs(v, depth) USING KEY (v) AS (
    SELECT source, 0 FROM params WHERE graph = 'kron'
    UNION
    SELECT e.dst, min(b.depth) + 1
    FROM bfs AS b
    JOIN kron AS e ON e.src = b.v
    WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs AS r WHERE r.v = e.dst)
    GROUP BY e.dst
)
SELECT depth, count(*) AS vertices FROM bfs GROUP BY depth;

-- kron/sssp
WITH RECURSIVE sssp(v, dist) USING KEY (v) AS (
    SELECT source, CAST(0 AS DOUBLE) FROM params WHERE graph = 'kron'
    UNION
    SELECT e.dst, min(s.dist + e.weight)
    FROM sssp AS s
    JOIN kron AS e ON e.src = s.v
    LEFT JOIN recurring.sssp AS r ON r.v = e.dst
    GROUP BY e.dst, r.dist
    HAVING r.dist IS NULL OR min(s.dist + e.weight) < r.dist
)
SELECT count(*) AS reached, max(dist) AS farthest, sum(dist) AS total FROM sssp;

-- kron/pr
WITH RECURSIVE
outdeg AS (SELECT src AS v, count(*) AS d FROM kron GROUP BY src),
pr(v, rank, delta, it) USING KEY (v) AS (
    SELECT id, CAST(1 AS DOUBLE) / (SELECT count(*) FROM vertex), CAST(1 AS DOUBLE), 0 FROM vertex
    UNION
    SELECT v, rank, abs(rank - old), it
    FROM (
        SELECT p.v, 0.15 / n.n + 0.85 * coalesce(c.s, 0) AS rank, p.rank AS old, p.it + 1 AS it
        FROM pr AS p
        CROSS JOIN (SELECT count(*) AS n FROM vertex) AS n
        LEFT JOIN (
            SELECT e.dst AS v, sum(q.rank / o.d) AS s
            FROM pr AS q
            JOIN outdeg AS o ON o.v = q.v
            JOIN kron AS e ON e.src = q.v
            GROUP BY e.dst
        ) AS c ON c.v = p.v
        WHERE p.it < 20 AND (SELECT sum(delta) FROM pr) >= 1e-4
    ) AS step
)
SELECT count(*) AS vertices, sum(rank) AS total, max(rank) AS top, max(it) AS iterations FROM pr;

-- kron/cc
WITH RECURSIVE cc(v, comp) USING KEY (v) AS (
    SELECT id, id FROM vertex
    UNION
    SELECT e.dst, min(c.comp)
    FROM cc AS c
    JOIN kron AS e ON e.src = c.v
    JOIN recurring.cc AS r ON r.v = e.dst
    GROUP BY e.dst, r.comp
    HAVING min(c.comp) < r.comp
)
SELECT count(*) AS components, max(size) AS largest FROM (SELECT comp, count(*) AS size FROM cc GROUP BY comp) AS c;

-- kron/tc
WITH
degree AS (SELECT src AS v, count(*) AS d FROM kron GROUP BY src),
ranked AS (SELECT v, row_number() OVER (ORDER BY d, v) AS r FROM degree),
fwd AS (
    SELECT e.src AS a, e.dst AS b, rb.r AS rb
    FROM kron AS e
    JOIN ranked AS ra ON ra.v = e.src
    JOIN ranked AS rb ON rb.v = e.dst
    WHERE ra.r < rb.r
)
SELECT count(*) AS triangles
FROM fwd AS x
JOIN fwd AS y ON y.a = x.a AND y.rb > x.rb
JOIN fwd AS z ON z.a = x.b AND z.b = y.b;

-- urand/bfs
WITH RECURSIVE bfs(v, depth) USING KEY (v) AS (
    SELECT source, 0 FROM params WHERE graph = 'urand'
    UNION
    SELECT e.dst, min(b.depth) + 1
    FROM bfs AS b
    JOIN urand AS e ON e.src = b.v
    WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs AS r WHERE r.v = e.dst)
    GROUP BY e.dst
)
SELECT depth, count(*) AS vertices FROM bfs GROUP BY depth;

-- urand/sssp
WITH RECURSIVE sssp(v, dist) USING KEY (v) AS (
    SELECT source, CAST(0 AS DOUBLE) FROM params WHERE graph = 'urand'
    UNION
    SELECT e.dst, min(s.dist + e.weight)
    FROM sssp AS s
    JOIN urand AS e ON e.src = s.v
    LEFT JOIN recurring.sssp AS r ON r.v = e.dst
    GROUP BY e.dst, r.dist
    HAVING r.dist IS NULL OR min(s.dist + e.weight) < r.dist
)
SELECT count(*) AS reached, max(dist) AS farthest, sum(dist) AS total FROM sssp;

-- urand/pr
WITH RECURSIVE
outdeg AS (SELECT src AS v, count(*) AS d FROM urand GROUP BY src),
pr(v, rank, delta, it) USING KEY (v) AS (
    SELECT id, CAST(1 AS DOUBLE) / (SELECT count(*) FROM vertex), CAST(1 AS DOUBLE), 0 FROM vertex
    UNION
    SELECT v, rank, abs(rank - old), it
    FROM (
        SELECT p.v, 0.15 / n.n + 0.85 * coalesce(c.s, 0) AS rank, p.rank AS old, p.it + 1 AS it
        FROM pr AS p
        CROSS JOIN (SELECT count(*) AS n FROM vertex) AS n
        LEFT JOIN (
            SELECT e.dst AS v, sum(q.rank / o.d) AS s
            FROM pr AS q
            JOIN outdeg AS o ON o.v = q.v
            JOIN urand AS e ON e.src = q.v
            GROUP BY e.dst
        ) AS c ON c.v = p.v
        WHERE p.it < 20 AND (SELECT sum(delta) FROM pr) >= 1e-4
    ) AS step
)
SELECT count(*) AS vertices, sum(rank) AS total, max(rank) AS top, max(it) AS iterations FROM pr;

-- urand/cc
WITH RECURSIVE cc(v, comp) USING KEY (v) AS (
    SELECT id, id FROM vertex
    UNION
    SELECT e.dst, min(c.comp)
    FROM cc AS c
    JOIN urand AS e ON e.src = c.v
    JOIN recurring.cc AS r ON r.v = e.dst
    GROUP BY e.dst, r.comp
    HAVING min(c.comp) < r.comp
)
SELECT count(*) AS components, max(size) AS largest FROM (SELECT comp, count(*) AS size FROM cc GROUP BY comp) AS c;

-- urand/tc
WITH
degree AS (SELECT src AS v, count(*) AS d FROM urand GROUP BY src),
ranked AS (SELECT v, row_number() OVER (ORDER BY d, v) AS r FROM degree),
fwd AS (
    SELECT e.src AS a, e.dst AS b, rb.r AS rb
    FROM urand AS e
    JOIN ranked AS ra ON ra.v = e.src
    JOIN ranked AS rb ON rb.v = e.dst
    WHERE ra.r < rb.r
)
SELECT count(*) AS triangles
FROM fwd AS x
JOIN fwd AS y ON y.a = x.a AND y.rb > x.rb
JOIN fwd AS z ON z.a = x.b AND z.b = y.b;
