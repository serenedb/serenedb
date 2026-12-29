// @prepare
CALL project_graph('kron', ['Vertex'], ['Kron']);
CALL project_graph('urand', ['Vertex'], ['Urand']);

// kron/bfs
MATCH (s:Vertex {id: {{kron_source}}})-[e:Kron* SHORTEST 1..30]->(t:Vertex)
RETURN length(e) AS depth, count(*) AS vertices
UNION ALL
RETURN 0 AS depth, 1 AS vertices;

// kron/sssp
MATCH (s:Vertex {id: {{kron_source}}})-[e:Kron* WSHORTEST(weight) 1..30]->(t:Vertex)
RETURN count(*) + 1 AS reached, max(cost(e)) AS farthest, sum(cost(e)) AS total;

// kron/pr check=none note=20_iterations_with_its_own_tolerance_rule_and_no_iteration_count
CALL page_rank('kron', dampingFactor := 0.85, maxIterations := 20, tolerance := 0.0001)
RETURN count(*) AS vertices, sum(rank) AS total, max(rank) AS top, 0 AS iterations;

// kron/cc
CALL weakly_connected_components('kron')
WITH group_id, count(*) AS size
RETURN count(*) AS components, max(size) AS largest;

// kron/tc
MATCH (a:Vertex)-[:Kron]->(b:Vertex)-[:Kron]->(c:Vertex)-[:Kron]->(a)
WHERE a.id < b.id AND b.id < c.id
RETURN count(*) AS triangles;

// urand/bfs
MATCH (s:Vertex {id: {{urand_source}}})-[e:Urand* SHORTEST 1..30]->(t:Vertex)
RETURN length(e) AS depth, count(*) AS vertices
UNION ALL
RETURN 0 AS depth, 1 AS vertices;

// urand/sssp
MATCH (s:Vertex {id: {{urand_source}}})-[e:Urand* WSHORTEST(weight) 1..30]->(t:Vertex)
RETURN count(*) + 1 AS reached, max(cost(e)) AS farthest, sum(cost(e)) AS total;

// urand/pr check=none note=20_iterations_with_its_own_tolerance_rule_and_no_iteration_count
CALL page_rank('urand', dampingFactor := 0.85, maxIterations := 20, tolerance := 0.0001)
RETURN count(*) AS vertices, sum(rank) AS total, max(rank) AS top, 0 AS iterations;

// urand/cc
CALL weakly_connected_components('urand')
WITH group_id, count(*) AS size
RETURN count(*) AS components, max(size) AS largest;

// urand/tc
MATCH (a:Vertex)-[:Urand]->(b:Vertex)-[:Urand]->(c:Vertex)-[:Urand]->(a)
WHERE a.id < b.id AND b.id < c.id
RETURN count(*) AS triangles;
