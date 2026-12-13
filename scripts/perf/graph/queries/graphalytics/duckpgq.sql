-- bfs skip=ANY_SHORTEST_from_one_source_to_every_vertex_exhausts_16_GB_on_wiki-Talk

-- sssp skip=no_weighted_shortest_path_in_MATCH

-- pr check=none note=fixed_damping_and_convergence_rule,_no_iteration_count
SELECT count(*) AS vertices, sum(pagerank) AS total, max(pagerank) AS top, min(pagerank) AS bottom
FROM pagerank(graph, Vertex, Edge);

-- wcc
SELECT count(*) AS components, max(size) AS largest
FROM (SELECT componentId, count(*) AS size FROM weakly_connected_component(graph, Vertex, Edge) GROUP BY componentId);

-- cdlp skip=no_label_propagation_function

-- lcc check=none note=clustering_coefficient_of_the_undirected_graph
SELECT count(*) FILTER (WHERE local_clustering_coefficient > 0) AS clustered, sum(local_clustering_coefficient) AS total
FROM local_clustering_coefficient(graph, Vertex, Edge);
