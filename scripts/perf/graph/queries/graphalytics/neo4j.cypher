// @prepare
CALL gds.graph.project('graph', 'Vertex', {Edge: {properties: 'weight'}}) YIELD nodeCount RETURN nodeCount;
CALL gds.graph.project('undirected', 'Vertex', {Edge: {orientation: 'UNDIRECTED', aggregation: 'SINGLE'}})
YIELD nodeCount RETURN nodeCount;

// bfs
MATCH (s:Vertex {id: {{bfs_source}}})
CALL gds.allShortestPaths.delta.stream('graph', {sourceNode: s}) YIELD totalCost
WITH toInteger(totalCost) AS depth, count(*) AS vertices
WITH collect([depth, vertices]) AS levels, sum(vertices) AS reached
MATCH (v:Vertex)
WITH levels, reached, count(v) AS total
UNWIND levels + [[9223372036854775807, total - reached]] AS level
WITH level WHERE level[1] > 0
RETURN level[0] AS depth, level[1] AS vertices;

// sssp
MATCH (s:Vertex {id: {{sssp_source}}})
CALL gds.allShortestPaths.delta.stream('graph', {sourceNode: s, relationshipWeightProperty: 'weight'}) YIELD totalCost
RETURN count(*) AS reached, max(totalCost) AS farthest, sum(totalCost) AS total;

// pr check=none note=dangling_vertices_keep_their_rank_and_scores_are_not_normalized
CALL gds.pageRank.stream('graph', {dampingFactor: {{pr_damping}}, maxIterations: {{pr_iterations}}, tolerance: 0.0})
YIELD score
RETURN count(*) AS vertices, sum(score) AS total, max(score) AS top, min(score) AS bottom;

// wcc
CALL gds.wcc.stream('graph') YIELD componentId
WITH componentId, count(*) AS size
RETURN count(*) AS components, max(size) AS largest;

// cdlp check=none note=asynchronous_label_propagation,_not_the_deterministic_synchronous_one
CALL gds.labelPropagation.stream('undirected', {maxIterations: {{cdlp_iterations}}}) YIELD communityId
WITH communityId, count(*) AS size
RETURN count(*) AS communities, max(size) AS largest;

// lcc check=none note=clustering_coefficient_of_the_undirected_graph
CALL gds.localClusteringCoefficient.stream('undirected') YIELD localClusteringCoefficient AS lcc
RETURN sum(CASE WHEN lcc > 0 THEN 1 ELSE 0 END) AS clustered, sum(lcc) AS total;
