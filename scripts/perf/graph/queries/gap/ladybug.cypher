// kron/bfs
MATCH (s:Vertex {id: {{kron_source}}})-[e:Kron* SHORTEST 1..30]->(t:Vertex)
RETURN length(e) AS depth, count(*) AS vertices
UNION ALL
RETURN 0 AS depth, 1 AS vertices;

// kron/sssp
MATCH (s:Vertex {id: {{kron_source}}})-[e:Kron* WSHORTEST(weight) 1..30]->(t:Vertex)
RETURN count(*) + 1 AS reached, max(cost(e)) AS farthest, sum(cost(e)) AS total;

// kron/pr skip=the_published_algo_extension_does_not_load

// kron/cc skip=the_published_algo_extension_does_not_load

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

// urand/pr skip=the_published_algo_extension_does_not_load

// urand/cc skip=the_published_algo_extension_does_not_load

// urand/tc
MATCH (a:Vertex)-[:Urand]->(b:Vertex)-[:Urand]->(c:Vertex)-[:Urand]->(a)
WHERE a.id < b.id AND b.id < c.id
RETURN count(*) AS triangles;
