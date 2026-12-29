////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/function/graph/graph_function.hpp"

namespace duckdb {
namespace {

constexpr GraphFunction kVertexSimilarity[] = {
  {.name = "adamic_adar",
   .kind = GraphFunctionKind::PAIR,
   .parameters = {{.name = "top_k", .type = "bigint", .default_value = "10"}},
   .results = {{.name = "source", .type = "vertex", .column = "src"},
               {.name = "target", .type = "vertex", .column = "dst"},
               {.name = "score", .type = "double"}},
   .description = "Pairs of vertices without an edge, scored by their common "
                  "neighbors, rarely connected ones counting more",
   .query = R"(
WITH
neighbour AS (
    SELECT DISTINCT a, b
    FROM (SELECT src AS a, dst AS b FROM edge UNION ALL SELECT dst, src FROM edge) AS link
    WHERE a <> b
),
degree AS (SELECT a AS v, count(*) AS neighbours FROM neighbour GROUP BY a),
shared AS (
    SELECT x.a AS a, y.a AS b, round(sum((1 / ln(d.neighbours))::DECIMAL(18, 17)), 14)::DOUBLE AS score
    FROM neighbour AS x
    JOIN neighbour AS y ON y.b = x.b AND y.a > x.a
    JOIN degree AS d ON d.v = x.b
    GROUP BY x.a, y.a
),
missing AS (
    SELECT s.a, s.b, s.score
    FROM shared AS s
    WHERE NOT EXISTS (SELECT 1 FROM neighbour AS n WHERE n.a = s.a AND n.b = s.b)
)
SELECT src, dst, score
FROM (SELECT a AS src, b AS dst, score FROM missing UNION ALL SELECT b, a, score FROM missing) AS pair
QUALIFY row_number() OVER (PARTITION BY src ORDER BY score DESC, dst)
    <= CASE WHEN top_k >= 1 THEN top_k ELSE error('top_k must be at least 1') END
)"},
  {.name = "fast_random_projection",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "dimensions", .type = "bigint", .default_value = "128"},
      {.name = "iteration_weights",
       .type = "double[]",
       .default_value = "[0.0, 1.0, 1.0]"},
      {.name = "self_influence", .type = "double", .default_value = "0.0"},
      {.name = "normalization_strength",
       .type = "double",
       .default_value = "0.0"},
      {.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "embedding", .type = "float[]"}},
   .weighted = true,
   .description =
     "A vector that is similar for vertices with similar surroundings",
   .query = R"(
WITH RECURSIVE
setting AS (
    SELECT
        CASE
            WHEN (dimensions >= 1) IS NOT TRUE THEN error('dimensions must be at least 1')
            WHEN (len(iteration_weights) >= 1) IS NOT TRUE THEN error('iteration_weights must have at least one entry')
            WHEN list_contains(list_transform(iteration_weights, lambda x: x IS NULL), true)
                THEN error('iteration_weights must not contain NULL')
            ELSE dimensions
        END::BIGINT AS size,
        list_prepend(self_influence::DOUBLE, iteration_weights::DOUBLE[]) AS factors
),
link AS (
    SELECT src AS v, dst AS neighbor, sum(weight) AS weight
    FROM (
        SELECT src, dst, CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END AS weight
        FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
    )
    GROUP BY src, dst
),
total AS (
    SELECT v, sum(weight) AS weight FROM link GROUP BY v HAVING sum(weight) > 0
),
share AS (
    SELECT l.v, l.neighbor, l.weight / t.weight AS share
    FROM link AS l JOIN total AS t USING (v)
),
layer AS (
    SELECT
        s.v,
        block,
        0 AS iteration,
        CASE
            WHEN 16 * block + COLUMNS('^x') >= size THEN 0
            ELSE CASE hash(hash(seed::BIGINT, s.v, 16 * block + COLUMNS('^x'))) % 6 WHEN 0 THEN 1 WHEN 1 THEN -1 ELSE 0 END
        END * scale AS '\0'
    FROM (
        SELECT v, sqrt(3::DOUBLE / size) * coalesce(t.weight ^ normalization_strength, 1) AS scale, size
        FROM vertex LEFT JOIN total AS t USING (v) CROSS JOIN setting
    ) AS s
    CROSS JOIN generate_series(0, (SELECT (size - 1) // 16 FROM setting)) AS b(block)
    CROSS JOIN (
        SELECT
            0 AS x0, 1 AS x1, 2 AS x2, 3 AS x3, 4 AS x4, 5 AS x5, 6 AS x6, 7 AS x7,
            8 AS x8, 9 AS x9, 10 AS x10, 11 AS x11, 12 AS x12, 13 AS x13, 14 AS x14, 15 AS x15
    ) AS place
    UNION ALL
    SELECT s.v, l.block, l.iteration + 1, sum(COLUMNS('^x') * s.share)
    FROM layer AS l JOIN share AS s ON s.neighbor = l.v
    WHERE l.iteration < len(iteration_weights)
    GROUP BY s.v, l.block, l.iteration
),
measured AS (
    SELECT v, iteration, CASE WHEN length > 1e-13 * max(length) OVER () THEN length END AS length
    FROM (
        SELECT v, iteration, sqrt(sum(list_inner_product(part, part))) AS length
        FROM (SELECT v, iteration, [*COLUMNS('^x')] AS part FROM layer)
        GROUP BY v, iteration
    )
),
weighted AS (
    SELECT v, block, sum(COLUMNS('^x') * factor)
    FROM (
        SELECT l.* EXCLUDE (iteration), coalesce(factors[l.iteration + 1] / m.length, 0) AS factor
        FROM layer AS l JOIN measured AS m USING (v, iteration) CROSS JOIN setting
    )
    GROUP BY v, block
),
vector AS (
    SELECT v, flatten(list(part ORDER BY block)) AS embedding
    FROM (SELECT v, block, [*COLUMNS('^x')] AS part FROM weighted)
    GROUP BY v
)
SELECT v, embedding[1:dimensions]::FLOAT[] AS embedding FROM vector
)"},
  {.name = "k_nearest_neighbors",
   .kind = GraphFunctionKind::PAIR,
   .inputs = {{.name = "embedding",
               .kind = GraphInputKind::PROPERTY,
               .type = "float[]"}},
   .parameters = {{.name = "top_k", .type = "bigint", .default_value = "10"},
                  {.name = "metric",
                   .type = "text",
                   .default_value = "'cosine'"}},
   .results = {{.name = "source", .type = "vertex", .column = "src"},
               {.name = "target", .type = "vertex", .column = "dst"},
               {.name = "distance", .type = "double"}},
   .description = "The vertices with the nearest embeddings for every vertex",
   .query = R"(
WITH
nearest AS (
    SELECT a.v AS src, unnest(min({
        distance: CASE metric
            WHEN 'cosine' THEN list_cosine_distance(a.embedding, b.embedding)
            WHEN 'euclidean' THEN list_distance(a.embedding, b.embedding)
            ELSE error('metric must be cosine or euclidean')
        END,
        dst: b.v
    }, CASE WHEN top_k >= 1 THEN top_k ELSE error('top_k must be at least 1') END)) AS found
    FROM vertex AS a JOIN vertex AS b ON b.v <> a.v
    WHERE a.embedding IS NOT NULL AND b.embedding IS NOT NULL
    GROUP BY a.v
)
SELECT src, found.dst, found.distance::DOUBLE AS distance FROM nearest
)"},
  {.name = "node_similarity",
   .kind = GraphFunctionKind::PAIR,
   .parameters =
     {{.name = "metric", .type = "text", .default_value = "'jaccard'"},
      {.name = "top_k", .type = "bigint", .default_value = "10"},
      {.name = "min_similarity", .type = "double", .default_value = "0.0"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "source", .type = "vertex", .column = "src"},
               {.name = "target", .type = "vertex", .column = "dst"},
               {.name = "similarity", .type = "double"}},
   .description =
     "The most similar vertices for every vertex, by their common neighbors",
   .query = R"(
WITH
neighbour AS (
    SELECT DISTINCT a, b
    FROM (
        SELECT src AS a, dst AS b FROM edge
        UNION ALL
        SELECT dst, src FROM edge WHERE NOT directed
    ) AS link
    WHERE a <> b
),
degree AS (SELECT a AS v, count(*) AS neighbours FROM neighbour GROUP BY a),
shared AS (
    SELECT x.a AS a, y.a AS b, count(*)::DOUBLE AS neighbours
    FROM neighbour AS x JOIN neighbour AS y ON y.b = x.b AND y.a > x.a
    GROUP BY x.a, y.a
),
scored AS (
    SELECT s.a, s.b,
        CASE metric
            WHEN 'jaccard' THEN s.neighbours / (x.neighbours + y.neighbours - s.neighbours)
            WHEN 'overlap' THEN s.neighbours / least(x.neighbours, y.neighbours)
            WHEN 'cosine' THEN sqrt(s.neighbours * s.neighbours / (x.neighbours * y.neighbours))
            WHEN 'common_neighbors' THEN s.neighbours
            ELSE error('metric must be jaccard, overlap, cosine or common_neighbors')
        END AS similarity
    FROM shared AS s JOIN degree AS x ON x.v = s.a JOIN degree AS y ON y.v = s.b
)
SELECT src, dst, similarity
FROM (SELECT a AS src, b AS dst, similarity FROM scored UNION ALL SELECT b, a, similarity FROM scored) AS pair
WHERE similarity >= min_similarity
QUALIFY row_number() OVER (PARTITION BY src ORDER BY similarity DESC, dst)
    <= CASE WHEN top_k >= 1 THEN top_k ELSE error('top_k must be at least 1') END
)"},
  {.name = "preferential_attachment",
   .kind = GraphFunctionKind::PAIR,
   .parameters = {{.name = "top_k", .type = "bigint", .default_value = "10"}},
   .results = {{.name = "source", .type = "vertex", .column = "src"},
               {.name = "target", .type = "vertex", .column = "dst"},
               {.name = "score", .type = "bigint"}},
   .description = "Pairs of vertices without an edge, scored by the product of "
                  "their numbers of neighbors",
   .query = R"(
WITH
neighbour AS (
    SELECT DISTINCT a, b
    FROM (SELECT src AS a, dst AS b FROM edge UNION ALL SELECT dst, src FROM edge) AS link
    WHERE a <> b
),
ranked AS (
    SELECT a AS v, count(*) AS neighbours, row_number() OVER (ORDER BY count(*) DESC, a) AS place
    FROM neighbour
    GROUP BY a
),
candidate AS (
    SELECT v, neighbours, unnest(generate_series(1, neighbours + 1
        + CASE WHEN top_k >= 1 THEN top_k ELSE error('top_k must be at least 1') END)) AS place
    FROM ranked
)
SELECT c.v AS src, r.v AS dst, c.neighbours * r.neighbours AS score
FROM candidate AS c JOIN ranked AS r ON r.place = c.place
WHERE r.v <> c.v AND NOT EXISTS (SELECT 1 FROM neighbour AS n WHERE n.a = c.v AND n.b = r.v)
QUALIFY row_number() OVER (PARTITION BY c.v ORDER BY r.place) <= top_k
)"},
  {.name = "resource_allocation",
   .kind = GraphFunctionKind::PAIR,
   .parameters = {{.name = "top_k", .type = "bigint", .default_value = "10"}},
   .results = {{.name = "source", .type = "vertex", .column = "src"},
               {.name = "target", .type = "vertex", .column = "dst"},
               {.name = "score", .type = "double"}},
   .description = "Pairs of vertices without an edge, scored by what common "
                  "neighbors would pass on between them",
   .query = R"(
WITH
neighbour AS (
    SELECT DISTINCT a, b
    FROM (SELECT src AS a, dst AS b FROM edge UNION ALL SELECT dst, src FROM edge) AS link
    WHERE a <> b
),
degree AS (SELECT a AS v, count(*) AS neighbours FROM neighbour GROUP BY a),
shared AS (
    SELECT x.a AS a, y.a AS b, round(sum((1::DOUBLE / d.neighbours)::DECIMAL(18, 18)), 14)::DOUBLE AS score
    FROM neighbour AS x
    JOIN neighbour AS y ON y.b = x.b AND y.a > x.a
    JOIN degree AS d ON d.v = x.b
    GROUP BY x.a, y.a
),
missing AS (
    SELECT s.a, s.b, s.score
    FROM shared AS s
    WHERE NOT EXISTS (SELECT 1 FROM neighbour AS n WHERE n.a = s.a AND n.b = s.b)
)
SELECT src, dst, score
FROM (SELECT a AS src, b AS dst, score FROM missing UNION ALL SELECT b, a, score FROM missing) AS pair
QUALIFY row_number() OVER (PARTITION BY src ORDER BY score DESC, dst)
    <= CASE WHEN top_k >= 1 THEN top_k ELSE error('top_k must be at least 1') END
)"},
};

}  // namespace

void RegisterVertexSimilarity(BuiltinFunctions& builtins) {
  for (const auto& function : kVertexSimilarity) {
    builtins.AddGraphFunction(function);
  }
}

}  // namespace duckdb
