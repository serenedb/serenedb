-- kron/bfs
SELECT depth, count(*) AS vertices
FROM GRAPH_TABLE (kron
    MATCH p = ANY SHORTEST (a:Vertex WHERE a.id = {{kron_source}})-[e:Kron]->*(b:Vertex)
    COLUMNS (path_length(p) AS depth, b.id AS id)
)
GROUP BY depth;

-- kron/sssp skip=no_weighted_shortest_path_in_MATCH

-- kron/pr check=none note=fixed_damping_and_convergence_rule,_no_iteration_count
SELECT count(*) AS vertices, sum(pagerank) AS total, max(pagerank) AS top, 0 AS iterations
FROM pagerank(kron, Vertex, Kron);

-- kron/cc
SELECT count(*) AS components, max(size) AS largest
FROM (SELECT componentId, count(*) AS size FROM weakly_connected_component(kron, Vertex, Kron) GROUP BY componentId);

-- kron/tc
SELECT count(*) AS triangles
FROM GRAPH_TABLE (kron
    MATCH (a:Vertex)-[e1:Kron]->(b:Vertex)-[e2:Kron]->(c:Vertex), (c:Vertex)-[e3:Kron]->(a:Vertex)
    WHERE a.id < b.id AND b.id < c.id
    COLUMNS (a.id AS id)
);

-- urand/bfs
SELECT depth, count(*) AS vertices
FROM GRAPH_TABLE (urand
    MATCH p = ANY SHORTEST (a:Vertex WHERE a.id = {{urand_source}})-[e:Urand]->*(b:Vertex)
    COLUMNS (path_length(p) AS depth, b.id AS id)
)
GROUP BY depth;

-- urand/sssp skip=no_weighted_shortest_path_in_MATCH

-- urand/pr check=none note=fixed_damping_and_convergence_rule,_no_iteration_count
SELECT count(*) AS vertices, sum(pagerank) AS total, max(pagerank) AS top, 0 AS iterations
FROM pagerank(urand, Vertex, Urand);

-- urand/cc
SELECT count(*) AS components, max(size) AS largest
FROM (SELECT componentId, count(*) AS size FROM weakly_connected_component(urand, Vertex, Urand) GROUP BY componentId);

-- urand/tc
SELECT count(*) AS triangles
FROM GRAPH_TABLE (urand
    MATCH (a:Vertex)-[e1:Urand]->(b:Vertex)-[e2:Urand]->(c:Vertex), (c:Vertex)-[e3:Urand]->(a:Vertex)
    WHERE a.id < b.id AND b.id < c.id
    COLUMNS (a.id AS id)
);
