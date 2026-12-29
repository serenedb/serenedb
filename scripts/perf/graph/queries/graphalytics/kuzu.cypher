// @prepare
CALL project_graph('graph', ['Vertex'], ['Edge']);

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

// pr check=none note=dangling_vertices_keep_their_rank_instead_of_spreading_it
CALL page_rank('graph', dampingFactor := {{pr_damping}}, maxIterations := {{pr_iterations}}, tolerance := 0.0)
RETURN count(*) AS vertices, sum(rank) AS total, max(rank) AS top, min(rank) AS bottom;

// wcc
CALL weakly_connected_components('graph')
WITH group_id, count(*) AS size
RETURN count(*) AS components, max(size) AS largest;

// cdlp skip=no_label_propagation_function

// lcc skip=no_clustering_coefficient_function
