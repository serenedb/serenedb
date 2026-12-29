-- kron/bfs
SELECT depth, count(*) AS vertices
FROM GRAPH_TABLE (
    kron_graph
    MATCH p = ANY SHORTEST (s WHERE s.id = {{kron_source}})-[e]->*(v)
    COLUMNS (path_length(p) AS depth)
) AS b
GROUP BY depth;

-- kron/sssp
SELECT count(distance) AS reached, max(distance) AS farthest, sum(distance) AS total
FROM GRAPH_TABLE (
    shortest_paths(kron_graph, sources := id = {{kron_source}}, weight := weight)
    MATCH (v)
    COLUMNS (v.distance)
) AS s;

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
SELECT count(*) AS components, max(size) AS largest
FROM (
    SELECT component, count(*) AS size
    FROM GRAPH_TABLE (connected_components(kron_graph) MATCH (v) COLUMNS (v.component)) AS c
    GROUP BY component
) AS sizes;

-- kron/tc
SELECT CAST(sum(triangles) AS BIGINT) // 3 AS triangles
FROM GRAPH_TABLE (triangle_count(kron_graph) MATCH (v) COLUMNS (v.triangles)) AS t;

-- kron/bc
SELECT count(*) AS vertices, max(score) AS top, sum(score) AS total
FROM GRAPH_TABLE (betweenness_centrality(kron_graph, samples := 4) MATCH (v) COLUMNS (v.score)) AS b;

-- urand/bfs
SELECT depth, count(*) AS vertices
FROM GRAPH_TABLE (
    urand_graph
    MATCH p = ANY SHORTEST (s WHERE s.id = {{urand_source}})-[e]->*(v)
    COLUMNS (path_length(p) AS depth)
) AS b
GROUP BY depth;

-- urand/sssp
SELECT count(distance) AS reached, max(distance) AS farthest, sum(distance) AS total
FROM GRAPH_TABLE (
    shortest_paths(urand_graph, sources := id = {{urand_source}}, weight := weight)
    MATCH (v)
    COLUMNS (v.distance)
) AS s;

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
SELECT count(*) AS components, max(size) AS largest
FROM (
    SELECT component, count(*) AS size
    FROM GRAPH_TABLE (connected_components(urand_graph) MATCH (v) COLUMNS (v.component)) AS c
    GROUP BY component
) AS sizes;

-- urand/tc
SELECT CAST(sum(triangles) AS BIGINT) // 3 AS triangles
FROM GRAPH_TABLE (triangle_count(urand_graph) MATCH (v) COLUMNS (v.triangles)) AS t;

-- urand/bc
SELECT count(*) AS vertices, max(score) AS top, sum(score) AS total
FROM GRAPH_TABLE (betweenness_centrality(urand_graph, samples := 4) MATCH (v) COLUMNS (v.score)) AS b;
