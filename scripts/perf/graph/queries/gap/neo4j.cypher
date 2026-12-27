// @prepare
CALL gds.graph.project('kron', 'Vertex', {Kron: {properties: 'weight'}}) YIELD nodeCount RETURN nodeCount;
CALL gds.graph.project('kron_undirected', 'Vertex', {Kron: {orientation: 'UNDIRECTED', aggregation: 'SINGLE'}})
YIELD nodeCount RETURN nodeCount;
CALL gds.graph.project('urand', 'Vertex', {Urand: {properties: 'weight'}}) YIELD nodeCount RETURN nodeCount;
CALL gds.graph.project('urand_undirected', 'Vertex', {Urand: {orientation: 'UNDIRECTED', aggregation: 'SINGLE'}})
YIELD nodeCount RETURN nodeCount;

// kron/bfs
MATCH (s:Vertex {id: {{kron_source}}})
CALL gds.allShortestPaths.delta.stream('kron', {sourceNode: s}) YIELD totalCost
RETURN toInteger(totalCost) AS depth, count(*) AS vertices;

// kron/sssp
MATCH (s:Vertex {id: {{kron_source}}})
CALL gds.allShortestPaths.delta.stream('kron', {sourceNode: s, relationshipWeightProperty: 'weight'}) YIELD totalCost
RETURN count(*) AS reached, max(totalCost) AS farthest, sum(totalCost) AS total;

// kron/pr check=none note=scores_are_not_normalized_and_its_tolerance_is_per_vertex
CALL gds.pageRank.stream('kron', {dampingFactor: 0.85, maxIterations: 20, tolerance: 0.0001}) YIELD score
RETURN count(*) AS vertices, sum(score) AS total, max(score) AS top, 0 AS iterations;

// kron/cc
CALL gds.wcc.stream('kron') YIELD componentId
WITH componentId, count(*) AS size
RETURN count(*) AS components, max(size) AS largest;

// kron/tc
CALL gds.triangleCount.stats('kron_undirected') YIELD globalTriangleCount
RETURN globalTriangleCount AS triangles;

// urand/bfs
MATCH (s:Vertex {id: {{urand_source}}})
CALL gds.allShortestPaths.delta.stream('urand', {sourceNode: s}) YIELD totalCost
RETURN toInteger(totalCost) AS depth, count(*) AS vertices;

// urand/sssp
MATCH (s:Vertex {id: {{urand_source}}})
CALL gds.allShortestPaths.delta.stream('urand', {sourceNode: s, relationshipWeightProperty: 'weight'}) YIELD totalCost
RETURN count(*) AS reached, max(totalCost) AS farthest, sum(totalCost) AS total;

// urand/pr check=none note=scores_are_not_normalized_and_its_tolerance_is_per_vertex
CALL gds.pageRank.stream('urand', {dampingFactor: 0.85, maxIterations: 20, tolerance: 0.0001}) YIELD score
RETURN count(*) AS vertices, sum(score) AS total, max(score) AS top, 0 AS iterations;

// urand/cc
CALL gds.wcc.stream('urand') YIELD componentId
WITH componentId, count(*) AS size
RETURN count(*) AS components, max(size) AS largest;

// urand/tc
CALL gds.triangleCount.stats('urand_undirected') YIELD globalTriangleCount
RETURN globalTriangleCount AS triangles;
