// bfs
MATCH (s:Vertex {id: {{bfs_source}}})-[e:Edge* SHORTEST 1..30]->(t:Vertex)
WITH length(e) AS depth, count(*) AS vertices
WITH collect([depth, vertices]) AS levels, CAST(sum(vertices) AS INT64) AS reached
MATCH (v:Vertex)
WITH levels, reached, count(*) AS total
UNWIND list_concat(levels, [[0, 1], [9223372036854775807, total - reached - 1]]) AS level
WITH level WHERE level[2] > 0
RETURN level[1] AS depth, level[2] AS vertices;

// sssp
MATCH (s:Vertex {id: {{sssp_source}}})-[e:Edge* WSHORTEST(weight) 1..30]->(t:Vertex)
RETURN count(*) + 1 AS reached, max(cost(e)) AS farthest, sum(cost(e)) AS total;

// pr skip=the_published_algo_extension_does_not_load

// wcc skip=the_published_algo_extension_does_not_load

// cdlp skip=no_label_propagation_function

// lcc skip=no_clustering_coefficient_function
