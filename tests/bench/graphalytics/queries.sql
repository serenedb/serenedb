-- bfs
WITH RECURSIVE bfs(v, depth) USING KEY (v) AS (
    SELECT bfs_source, 0 FROM params
    UNION
    SELECT e.dst, min(b.depth) + 1
    FROM bfs AS b
    JOIN edge AS e ON e.src = b.v
    WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs AS r WHERE r.v = e.dst)
    GROUP BY e.dst
)
SELECT coalesce(b.depth, 9223372036854775807) AS depth, count(*) AS vertices
FROM vertex AS v
LEFT JOIN bfs AS b ON b.v = v.id
GROUP BY 1;

-- sssp
WITH RECURSIVE sssp(v, dist) USING KEY (v) AS (
    SELECT sssp_source, CAST(0 AS DOUBLE) FROM params
    UNION
    SELECT e.dst, min(s.dist + e.weight)
    FROM sssp AS s
    JOIN edge AS e ON e.src = s.v
    LEFT JOIN recurring.sssp AS r ON r.v = e.dst
    GROUP BY e.dst, r.dist
    HAVING r.dist IS NULL OR min(s.dist + e.weight) < r.dist
)
SELECT count(*) AS reached, max(dist) AS farthest, sum(dist) AS total FROM sssp;

-- pr
WITH RECURSIVE
outdeg AS (SELECT src AS v, count(*) AS d FROM edge GROUP BY src),
pr(v, rank, it) USING KEY (v) AS (
    SELECT id, 1.0 / (SELECT count(*) FROM vertex), 0 FROM vertex
    UNION
    SELECT p.v, (1 - params.pr_damping) / n.n + params.pr_damping * (coalesce(c.s, 0) + dangling.s / n.n), p.it + 1
    FROM pr AS p
    CROSS JOIN params
    CROSS JOIN (SELECT count(*) AS n FROM vertex) AS n
    CROSS JOIN (
        SELECT coalesce(sum(q.rank), 0) AS s
        FROM pr AS q
        WHERE NOT EXISTS (SELECT 1 FROM outdeg AS o WHERE o.v = q.v)
    ) AS dangling
    LEFT JOIN (
        SELECT e.dst AS v, sum(q.rank / o.d) AS s
        FROM pr AS q
        JOIN outdeg AS o ON o.v = q.v
        JOIN edge AS e ON e.src = q.v
        GROUP BY e.dst
    ) AS c ON c.v = p.v
    WHERE p.it < params.pr_iterations
)
SELECT count(*) AS vertices, sum(rank) AS total, max(rank) AS top, min(rank) AS bottom FROM pr;

-- wcc
WITH RECURSIVE
nbr AS (SELECT src AS a, dst AS b FROM edge UNION ALL SELECT dst, src FROM edge),
wcc(v, comp) USING KEY (v) AS (
    SELECT id, id FROM vertex
    UNION
    SELECT n.b, min(w.comp)
    FROM wcc AS w
    JOIN nbr AS n ON n.a = w.v
    JOIN recurring.wcc AS r ON r.v = n.b
    GROUP BY n.b, r.comp
    HAVING min(w.comp) < r.comp
)
SELECT count(*) AS components, max(size) AS largest
FROM (SELECT comp, count(*) AS size FROM wcc GROUP BY comp) AS c;

-- cdlp
WITH RECURSIVE
nbr AS (SELECT src AS a, dst AS b FROM edge UNION ALL SELECT dst, src FROM edge),
cdlp(v, label, it) USING KEY (v) AS (
    SELECT id, id, 0 FROM vertex
    UNION
    SELECT c.v, coalesce(m.label, c.label), c.it + 1
    FROM cdlp AS c
    CROSS JOIN params
    LEFT JOIN (
        SELECT v, min(label) AS label
        FROM (
            SELECT v, label, k, max(k) OVER (PARTITION BY v) AS top
            FROM (
                SELECT n.a AS v, l.label, count(*) AS k
                FROM nbr AS n
                JOIN cdlp AS l ON l.v = n.b
                GROUP BY n.a, l.label
            ) AS counts
        ) AS ranked
        WHERE k = top
        GROUP BY v
    ) AS m ON m.v = c.v
    WHERE c.it < params.cdlp_iterations
)
SELECT count(*) AS communities, max(size) AS largest
FROM (SELECT label, count(*) AS size FROM cdlp GROUP BY label) AS c;

-- lcc
WITH
pairs AS (
    SELECT a, b, count(*) AS m
    FROM (SELECT src AS a, dst AS b FROM edge UNION ALL SELECT dst, src FROM edge) AS d
    WHERE a <> b
    GROUP BY a, b
),
deg AS (SELECT a AS v, count(*) AS d FROM pairs GROUP BY a),
ranked AS (SELECT v, d, row_number() OVER (ORDER BY d, v) AS r FROM deg),
fwd AS (
    SELECT p.a, p.b, p.m, rb.r AS rb
    FROM pairs AS p
    JOIN ranked AS ra ON ra.v = p.a
    JOIN ranked AS rb ON rb.v = p.b
    WHERE ra.r < rb.r
),
credit AS (
    SELECT CASE u.k WHEN 0 THEN x.a WHEN 1 THEN x.b ELSE y.b END AS v,
           CASE u.k WHEN 0 THEN z.m WHEN 1 THEN y.m ELSE x.m END AS t
    FROM fwd AS x
    JOIN fwd AS y ON y.a = x.a AND y.rb > x.rb
    JOIN fwd AS z ON z.a = x.b AND z.b = y.b
    CROSS JOIN (VALUES (0), (1), (2)) AS u(k)
),
lcc AS (
    SELECT v.id AS v, coalesce(t.t / (d.d * (d.d - 1.0)), 0) AS lcc
    FROM vertex AS v
    LEFT JOIN deg AS d ON d.v = v.id
    LEFT JOIN (SELECT v, sum(t) AS t FROM credit GROUP BY v) AS t ON t.v = v.id
)
SELECT count(*) FILTER (WHERE lcc > 0) AS clustered, sum(lcc) AS total FROM lcc;
