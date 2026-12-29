-- bfs
SELECT coalesce(b.depth, 9223372036854775807) AS depth, count(*) AS vertices
FROM vertex AS v
LEFT JOIN GRAPH_TABLE (
    network
    MATCH p = ANY SHORTEST (s WHERE s.id = {{bfs_source}})-[e]->*(v)
    COLUMNS (v.id, path_length(p) AS depth)
) AS b ON b.id = v.id
GROUP BY 1;

-- sssp
SELECT count(distance) AS reached, max(distance) AS farthest, sum(distance) AS total
FROM GRAPH_TABLE (
    shortest_paths(network, sources := id = {{sssp_source}}, weight := weight)
    MATCH (v)
    COLUMNS (v.distance)
) AS s;

-- pr
SELECT count(*) AS vertices, sum(rank) AS total, max(rank) AS top, min(rank) AS bottom
FROM GRAPH_TABLE (
    pagerank(network, damping := {{pr_damping}}, iterations := {{pr_iterations}}, tolerance := 0)
    MATCH (v)
    COLUMNS (v.rank)
) AS p;

-- wcc
SELECT count(*) AS components, max(size) AS largest
FROM (
    SELECT component, count(*) AS size
    FROM GRAPH_TABLE (connected_components(network) MATCH (v) COLUMNS (v.component)) AS c
    GROUP BY component
) AS sizes;

-- cdlp
SELECT count(*) AS communities, max(size) AS largest
FROM (
    SELECT community, count(*) AS size
    FROM GRAPH_TABLE (
        label_propagation(network, iterations := {{cdlp_iterations}})
        MATCH (v)
        COLUMNS (v.community)
    ) AS c
    GROUP BY community
) AS sizes;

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
