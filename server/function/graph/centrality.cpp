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

constexpr GraphFunction kCentrality[] = {
  {.name = "article_rank",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "damping", .type = "double", .default_value = "0.85"},
      {.name = "iterations", .type = "bigint", .default_value = "100"},
      {.name = "tolerance", .type = "double", .default_value = "1e-6"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "rank", .type = "double"}},
   .weighted = true,
   .description =
     "PageRank in which links from vertices with few links count less",
   .query = R"(
WITH RECURSIVE
total AS (
    SELECT CASE
        WHEN (damping BETWEEN 0 AND 1) IS NOT TRUE THEN error('damping must be between 0 and 1')
        WHEN (iterations >= 0) IS NOT TRUE THEN error('iterations must not be negative')
        WHEN (tolerance >= 0) IS NOT TRUE THEN error('tolerance must not be negative')
        ELSE count(*)
    END AS n
    FROM vertex
),
link AS MATERIALIZED (
    SELECT src, dst, weight / (sum(weight) OVER (PARTITION BY src) + sum(weight) OVER () / total.n) AS share
    FROM (
        SELECT
            src,
            dst,
            sum(CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END) AS weight
        FROM (
            SELECT src, dst, weight FROM edge
            UNION ALL
            SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
        )
        GROUP BY src, dst
    )
    CROSS JOIN total
    WHERE weight > 0
),
step(v, rank, change, iteration) USING KEY (v) AS (
    SELECT v, (1 - damping)::DOUBLE, (1 - damping)::DOUBLE, 0 FROM vertex
    UNION
    SELECT r.v, r.rank + n.change, n.change, n.iteration
    FROM (
        SELECT l.dst AS v, damping * sum(s.change * l.share) AS change, max(s.iteration) + 1 AS iteration
        FROM step AS s
        JOIN link AS l ON l.src = s.v
        WHERE s.iteration < iterations AND (SELECT sum(change) FROM step) >= (SELECT n FROM total) * tolerance
        GROUP BY l.dst
    ) AS n
    JOIN recurring.step AS r ON r.v = n.v
)
SELECT step.v, step.rank FROM step CROSS JOIN total
)"},
  {.name = "betweenness_centrality",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "normalized", .type = "boolean", .default_value = "true"},
      {.name = "samples", .type = "bigint", .default_value = "NULL"},
      {.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "score", .type = "double"}},
   .description =
     "How many shortest paths between other vertices pass through the vertex",
   .query = R"(
WITH RECURSIVE
source AS (
    SELECT v FROM vertex
    QUALIFY samples IS NULL OR row_number() OVER (ORDER BY md5(seed || ':' || v), v) <= samples
),
sample AS (
    SELECT CASE WHEN samples < 1 THEN error('samples must be at least 1') ELSE count(*) END AS n FROM source
),
link AS MATERIALIZED (
    SELECT src, dst FROM edge WHERE src <> dst
    UNION
    SELECT dst, src FROM edge WHERE src <> dst AND NOT directed
),
start AS MATERIALIZED (
    SELECT v, 1 + (row_number() OVER (ORDER BY v) - 1) // (SELECT 1 + 1000000 // (1 + count(*)) FROM vertex) AS batch
    FROM source
    WHERE v IN (SELECT src FROM link)
),
total(v, dependency, batch) USING KEY (v, sum(dependency), max(batch)) AS (
    SELECT v, 0::DOUBLE, 0::BIGINT FROM vertex
    UNION ALL
    (
        WITH RECURSIVE
        reached(source, v, distance, paths) USING KEY (source, v, min(distance), arg_min(paths, distance)) AS (
            SELECT v, v, 0, 1::DOUBLE FROM start WHERE batch = (SELECT max(batch) + 1 FROM total)
            UNION
            SELECT r.source, l.dst, r.distance + 1, sum(r.paths)
            FROM reached AS r
            JOIN link AS l ON l.src = r.v
            GROUP BY r.source, l.dst, r.distance
        ),
        dependent(source, v, distance, paths, dependency) AS (
            SELECT source, v, distance, paths, 0::DOUBLE
            FROM reached
            WHERE distance = (SELECT max(distance) FROM reached)
            UNION ALL
            SELECT r.source, r.v, r.distance, r.paths, coalesce(r.paths * n.share, 0)
            FROM reached AS r
            LEFT JOIN (
                SELECT d.source, l.src AS v, sum((1 + d.dependency) / d.paths) AS share
                FROM dependent AS d
                JOIN link AS l ON l.dst = d.v
                GROUP BY d.source, l.src
            ) AS n ON n.source = r.source AND n.v = r.v
            WHERE r.distance = (SELECT max(distance) FROM dependent) - 1
        )
        SELECT v, sum(CASE WHEN v <> source THEN dependency ELSE 0 END), (SELECT max(batch) + 1 FROM total)
        FROM dependent
        GROUP BY v
    )
),
others AS (
    SELECT
        t.v,
        (SELECT count(*) FROM vertex) AS vertices,
        sample.n - CASE WHEN s.v IS NULL THEN 0 ELSE 1 END AS sources,
        t.dependency
    FROM total AS t
    CROSS JOIN sample
    LEFT JOIN source AS s ON s.v = t.v
)
SELECT
    v,
    CASE
        WHEN vertices <= 2 THEN 0
        WHEN sources = 0 THEN NULL
        WHEN normalized THEN dependency / (sources * (vertices - 2))
        WHEN directed THEN dependency / sources * (vertices - 1)
        ELSE dependency / sources * (vertices - 1) / 2
    END AS score
FROM others
)"},
  {.name = "closeness_centrality",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "component_correction",
       .type = "boolean",
       .default_value = "true"},
      {.name = "samples", .type = "bigint", .default_value = "NULL"},
      {.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "score", .type = "double"}},
   .weighted = true,
   .asks_if_weighted = true,
   .description = "How near the vertex is to the vertices that reach it",
   .query = R"(
WITH RECURSIVE
source AS (
    SELECT v, row_number() OVER (ORDER BY md5(seed || ':' || v), v) AS position
    FROM vertex
    QUALIFY samples IS NULL OR position <= samples
),
sample AS (
    SELECT
        CASE WHEN samples < 1 THEN error('samples must be at least 1') ELSE count(*) END AS n,
        repeat('0', (count(*) + 1)::INTEGER)::VARBIT AS nobody
    FROM source
),
link AS MATERIALIZED (
    SELECT
        src,
        dst,
        min(CASE WHEN weight >= 0 OR NOT weighted THEN weight ELSE error('edge weights must not be negative') END) AS weight
    FROM (
        SELECT src, dst, weight FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge WHERE NOT directed
    )
    WHERE src <> dst
    GROUP BY src, dst
),
hop(v, sources, distance, reached, total) USING KEY (v) AS (
    SELECT
        vertex.v,
        CASE WHEN s.v IS NULL THEN sample.nobody ELSE set_bit(sample.nobody, s.position::INTEGER, 1) END,
        0,
        CASE WHEN s.v IS NULL THEN 0::BIGINT ELSE 1::BIGINT END,
        0::BIGINT
    FROM vertex
    CROSS JOIN sample
    LEFT JOIN source AS s ON s.v = vertex.v
    WHERE NOT weighted
    UNION
    SELECT v, sources, distance, bit_count(sources), total + distance * (bit_count(sources) - reached)
    FROM (
        SELECT h.v, h.sources | n.sources AS sources, n.distance, h.reached, h.total
        FROM (
            SELECT l.dst AS v, bit_or(f.sources) AS sources, max(f.distance) + 1 AS distance
            FROM hop AS f
            JOIN link AS l ON l.src = f.v
            GROUP BY l.dst
        ) AS n
        JOIN recurring.hop AS h ON h.v = n.v
    )
    WHERE bit_count(sources) > reached
),
start AS MATERIALIZED (
    SELECT v, 1 + (position - 1) // (SELECT 1 + 1000000 // (1 + count(*)) FROM vertex) AS batch FROM source
),
path(v, reached, total, batch) USING KEY (v, sum(reached), sum(total), max(batch)) AS (
    SELECT v, 0::BIGINT, 0::DOUBLE, 0::BIGINT FROM vertex WHERE weighted
    UNION ALL
    (
        WITH RECURSIVE nearest(source, v, distance) USING KEY (source, v, min(distance)) AS (
            SELECT v, v, 0::DOUBLE FROM start WHERE batch = (SELECT max(batch) + 1 FROM path)
            UNION
            SELECT n.source, l.dst, min(n.distance + l.weight)
            FROM nearest AS n
            JOIN link AS l ON l.src = n.v
            GROUP BY n.source, l.dst
        )
        SELECT v, count(*), sum(distance), (SELECT max(batch) + 1 FROM path) FROM nearest GROUP BY v
    )
),
farness AS (
    SELECT v, reached, total::DOUBLE AS total FROM hop
    UNION ALL
    SELECT v, reached, total FROM path
),
others AS (
    SELECT
        vertex.v,
        sample.n - CASE WHEN s.v IS NULL THEN 0 ELSE 1 END AS sources,
        coalesce(f.reached, 0) - CASE WHEN s.v IS NULL THEN 0 ELSE 1 END AS reached,
        f.total
    FROM vertex
    CROSS JOIN sample
    LEFT JOIN source AS s ON s.v = vertex.v
    LEFT JOIN farness AS f ON f.v = vertex.v
)
SELECT
    v,
    CASE
        WHEN total > 0 THEN reached / total * CASE WHEN component_correction THEN reached / sources::DOUBLE ELSE 1 END
        WHEN sources > 0 OR (SELECT count(*) FROM vertex) = 1 THEN 0
    END AS score
FROM others
)"},
  {.name = "degree",
   .kind = GraphFunctionKind::VERTEX,
   .results =
     {{.name = "in_degree", .type = "bigint"},
      {.name = "out_degree", .type = "bigint"},
      {.name = "degree", .type = "bigint"},
      {.name = "weighted_in_degree", .type = "double", .column = "in_weight"},
      {.name = "weighted_out_degree", .type = "double", .column = "out_weight"},
      {.name = "weighted_degree", .type = "double", .column = "weight"}},
   .weighted = true,
   .description =
     "The number and the total weight of the edges of the vertex, by direction",
   .query = R"(
WITH
incoming AS (SELECT dst AS v, count(*) AS degree, sum(weight) AS weight FROM edge GROUP BY dst),
outgoing AS (SELECT src AS v, count(*) AS degree, sum(weight) AS weight FROM edge GROUP BY src)
SELECT
    vertex.v,
    coalesce(i.degree, 0) AS in_degree,
    coalesce(o.degree, 0) AS out_degree,
    coalesce(i.degree, 0) + coalesce(o.degree, 0) AS degree,
    coalesce(i.weight, 0) AS in_weight,
    coalesce(o.weight, 0) AS out_weight,
    coalesce(i.weight, 0) + coalesce(o.weight, 0) AS weight
FROM vertex
LEFT JOIN incoming AS i ON i.v = vertex.v
LEFT JOIN outgoing AS o ON o.v = vertex.v
)"},
  {.name = "eccentricity",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "eccentricity", .type = "bigint"},
               {.name = "reachable", .type = "bigint"},
               {.name = "average_distance", .type = "double"}},
   .description = "The largest and the average distance from the vertex to the "
                  "vertices it reaches",
   .query = R"(
WITH RECURSIVE
link AS MATERIALIZED (
    SELECT src, dst FROM edge WHERE src <> dst
    UNION
    SELECT dst, src FROM edge WHERE NOT directed AND src <> dst
),
place AS MATERIALIZED (
    SELECT v, i // 16384 AS block, (i % 16384)::INTEGER AS bit, least(n, 16384)::INTEGER AS size
    FROM (SELECT v, row_number() OVER (ORDER BY v) - 1 AS i, count(*) OVER () AS n FROM vertex) AS numbered
),
part(block, v, distance, reached, total) AS (
    SELECT -1::BIGINT, NULL::BIGINT, 0::BIGINT, 0::BIGINT, 0::BIGINT
    UNION ALL
    SELECT * FROM (
        WITH RECURSIVE
        next AS (SELECT max(block) + 1 AS block FROM part),
        near(v, distance, reached, total, targets) USING KEY (v) AS (
            SELECT p.v, 0::BIGINT, 1::BIGINT, 0::BIGINT, set_bit(bitstring('0', p.size), p.bit, 1)
            FROM place AS p
            JOIN next ON next.block = p.block
            UNION
            SELECT v, distance, bit_count(targets), total + distance * (bit_count(targets) - reached), targets
            FROM (
                SELECT
                    c.v, c.distance, coalesce(r.reached, 0) AS reached, coalesce(r.total, 0) AS total,
                    coalesce(r.targets | c.targets, c.targets) AS targets
                FROM (
                    SELECT l.src AS v, max(n.distance) + 1 AS distance, bit_or(n.targets) AS targets
                    FROM near AS n
                    JOIN link AS l ON l.dst = n.v
                    GROUP BY l.src
                ) AS c
                LEFT JOIN recurring.near AS r ON r.v = c.v
            ) AS grown
            WHERE bit_count(targets) > reached
        )
        SELECT next.block, near.v, near.distance, near.reached, near.total FROM near CROSS JOIN next
    ) AS result
)
SELECT
    v, max(distance) AS eccentricity, sum(reached)::BIGINT - 1 AS reachable,
    sum(total)::DOUBLE / nullif(sum(reached) - 1, 0) AS average_distance
FROM part
WHERE block >= 0
GROUP BY v
)"},
  {.name = "edge_betweenness_centrality",
   .kind = GraphFunctionKind::EDGE,
   .parameters =
     {{.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "normalized", .type = "boolean", .default_value = "true"},
      {.name = "samples", .type = "bigint", .default_value = "NULL"},
      {.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "score", .type = "double"}},
   .description = "How many shortest paths between vertices pass over the edge",
   .query = R"(
WITH RECURSIVE
source AS (
    SELECT v FROM vertex
    QUALIFY samples IS NULL OR row_number() OVER (ORDER BY md5(seed || ':' || v), v) <= samples
),
sample AS (
    SELECT CASE WHEN samples < 1 THEN error('samples must be at least 1') ELSE count(*) END AS n FROM source
),
link AS MATERIALIZED (
    SELECT src, dst, count(*) AS edges
    FROM (
        SELECT src, dst FROM edge
        UNION ALL
        SELECT dst, src FROM edge WHERE NOT directed
    )
    WHERE src <> dst
    GROUP BY src, dst
),
start AS MATERIALIZED (
    SELECT v, 1 + (row_number() OVER (ORDER BY v) - 1) // (SELECT 1 + 1000000 // (1 + count(*)) FROM vertex) AS batch
    FROM source
    WHERE v IN (SELECT src FROM link)
),
total(src, dst, dependency, batch) USING KEY (src, dst, sum(dependency), max(batch)) AS (
    SELECT src, dst, 0::DOUBLE, 0::BIGINT FROM link
    UNION ALL
    (
        WITH RECURSIVE
        reached(source, v, distance, paths) USING KEY (source, v, min(distance), arg_min(paths, distance)) AS (
            SELECT v, v, 0, 1::DOUBLE FROM start WHERE batch = (SELECT max(batch) + 1 FROM total)
            UNION
            SELECT r.source, l.dst, r.distance + 1, sum(r.paths)
            FROM reached AS r
            JOIN link AS l ON l.src = r.v
            GROUP BY r.source, l.dst, r.distance
        ),
        dependent(source, v, distance, paths, dependency) AS (
            SELECT source, v, distance, paths, 0::DOUBLE
            FROM reached
            WHERE distance = (SELECT max(distance) FROM reached)
            UNION ALL
            SELECT r.source, r.v, r.distance, r.paths, coalesce(r.paths * n.share, 0)
            FROM reached AS r
            LEFT JOIN (
                SELECT d.source, l.src AS v, sum((1 + d.dependency) / d.paths) AS share
                FROM dependent AS d
                JOIN link AS l ON l.dst = d.v
                GROUP BY d.source, l.src
            ) AS n ON n.source = r.source AND n.v = r.v
            WHERE r.distance = (SELECT max(distance) FROM dependent) - 1
        )
        SELECT l.src, l.dst, sum(r.paths * (1 + d.dependency) / d.paths), (SELECT max(batch) + 1 FROM total)
        FROM dependent AS d
        JOIN link AS l ON l.dst = d.v
        JOIN reached AS r ON r.source = d.source AND r.v = l.src AND r.distance = d.distance - 1
        GROUP BY l.src, l.dst
    )
),
crossed AS (
    SELECT t.src, t.dst, t.dependency / l.edges AS dependency
    FROM total AS t
    JOIN link AS l ON l.src = t.src AND l.dst = t.dst
),
size AS (
    SELECT count(*) AS vertices, (SELECT n FROM sample) AS sources FROM vertex
)
SELECT
    e.e,
    (coalesce(along.dependency, 0) + coalesce(against.dependency, 0)) * CASE
        WHEN vertices < 2 THEN 0
        WHEN normalized THEN 1 / (sources * (vertices - 1))::DOUBLE
        WHEN directed THEN vertices / sources::DOUBLE
        ELSE vertices / sources::DOUBLE / 2
    END AS score
FROM edge AS e
CROSS JOIN size
LEFT JOIN crossed AS along ON along.src = e.src AND along.dst = e.dst
LEFT JOIN crossed AS against ON against.src = e.dst AND against.dst = e.src AND NOT directed
)"},
  {.name = "eigenvector_centrality",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "iterations", .type = "bigint", .default_value = "100"},
      {.name = "tolerance", .type = "double", .default_value = "1e-6"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "score", .type = "double"}},
   .weighted = true,
   .description =
     "A score that is high when vertices with a high score point to the vertex",
   .query = R"(
WITH RECURSIVE
total AS (
    SELECT CASE
        WHEN (iterations >= 0) IS NOT TRUE THEN error('iterations must not be negative')
        WHEN (tolerance >= 0) IS NOT TRUE THEN error('tolerance must not be negative')
        ELSE count(*)
    END AS n
    FROM vertex
),
link AS MATERIALIZED (
    SELECT
        src,
        dst,
        sum(CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END) AS weight
    FROM (
        SELECT src, dst, weight FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
    )
    GROUP BY src, dst
),
step(v, score, change, iteration) USING KEY (v) AS (
    SELECT vertex.v, 1 / sqrt(total.n), 'Infinity'::DOUBLE, 0
    FROM vertex
    CROSS JOIN total
    UNION
    SELECT v, score, abs(score - previous), iteration
    FROM (
        SELECT v, score / sqrt(sum(score * score) OVER ()) AS score, previous, iteration
        FROM (
            SELECT s.v, s.score + coalesce(r.score, 0) AS score, s.score AS previous, s.iteration + 1 AS iteration
            FROM step AS s
            LEFT JOIN (
                SELECT l.dst AS v, sum(f.score * l.weight) AS score
                FROM step AS f
                JOIN link AS l ON l.src = f.v
                GROUP BY l.dst
            ) AS r ON r.v = s.v
            WHERE s.iteration < iterations AND (SELECT sqrt(sum(change * change)) FROM step) >= tolerance
        )
    )
)
SELECT v, score FROM step
)"},
  {.name = "harmonic_centrality",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "normalized", .type = "boolean", .default_value = "false"},
      {.name = "samples", .type = "bigint", .default_value = "NULL"},
      {.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "score", .type = "double"}},
   .weighted = true,
   .asks_if_weighted = true,
   .description =
     "The sum of 1 / distance from every other vertex to the vertex",
   .query = R"(
WITH RECURSIVE
source AS (
    SELECT v, row_number() OVER (ORDER BY md5(seed || ':' || v), v) AS position
    FROM vertex
    QUALIFY samples IS NULL OR position <= samples
),
sample AS (
    SELECT
        CASE WHEN samples < 1 THEN error('samples must be at least 1') ELSE count(*) END AS n,
        repeat('0', (count(*) + 1)::INTEGER)::VARBIT AS nobody
    FROM source
),
link AS MATERIALIZED (
    SELECT
        src,
        dst,
        min(CASE WHEN weight >= 0 OR NOT weighted THEN weight ELSE error('edge weights must not be negative') END) AS weight
    FROM (
        SELECT src, dst, weight FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge WHERE NOT directed
    )
    WHERE src <> dst
    GROUP BY src, dst
),
hop(v, sources, distance, reached, total) USING KEY (v) AS (
    SELECT
        vertex.v,
        CASE WHEN s.v IS NULL THEN sample.nobody ELSE set_bit(sample.nobody, s.position::INTEGER, 1) END,
        0,
        CASE WHEN s.v IS NULL THEN 0::BIGINT ELSE 1::BIGINT END,
        0::DOUBLE
    FROM vertex
    CROSS JOIN sample
    LEFT JOIN source AS s ON s.v = vertex.v
    WHERE NOT weighted
    UNION
    SELECT v, sources, distance, bit_count(sources), total + (bit_count(sources) - reached) / distance::DOUBLE
    FROM (
        SELECT h.v, h.sources | n.sources AS sources, n.distance, h.reached, h.total
        FROM (
            SELECT l.dst AS v, bit_or(f.sources) AS sources, max(f.distance) + 1 AS distance
            FROM hop AS f
            JOIN link AS l ON l.src = f.v
            GROUP BY l.dst
        ) AS n
        JOIN recurring.hop AS h ON h.v = n.v
    )
    WHERE bit_count(sources) > reached
),
start AS MATERIALIZED (
    SELECT v, 1 + (position - 1) // (SELECT 1 + 1000000 // (1 + count(*)) FROM vertex) AS batch FROM source
),
path(v, total, batch) USING KEY (v, sum(total), max(batch)) AS (
    SELECT v, 0::DOUBLE, 0::BIGINT FROM vertex WHERE weighted
    UNION ALL
    (
        WITH RECURSIVE nearest(source, v, distance) USING KEY (source, v, min(distance)) AS (
            SELECT v, v, 0::DOUBLE FROM start WHERE batch = (SELECT max(batch) + 1 FROM path)
            UNION
            SELECT n.source, l.dst, min(n.distance + l.weight)
            FROM nearest AS n
            JOIN link AS l ON l.src = n.v
            GROUP BY n.source, l.dst
        )
        SELECT v, sum(CASE WHEN distance > 0 THEN 1 / distance ELSE 0 END), (SELECT max(batch) + 1 FROM path)
        FROM nearest
        GROUP BY v
    )
),
nearness AS (
    SELECT v, total FROM hop
    UNION ALL
    SELECT v, total FROM path
),
others AS (
    SELECT
        vertex.v,
        sample.n - CASE WHEN s.v IS NULL THEN 0 ELSE 1 END AS sources,
        coalesce(n.total, 0) AS total
    FROM vertex
    CROSS JOIN sample
    LEFT JOIN source AS s ON s.v = vertex.v
    LEFT JOIN nearness AS n ON n.v = vertex.v
)
SELECT
    v,
    CASE
        WHEN sources > 0 THEN total / sources * CASE WHEN normalized THEN 1 ELSE (SELECT count(*) - 1 FROM vertex) END
        WHEN (SELECT count(*) FROM vertex) = 1 THEN 0
    END AS score
FROM others
)"},
  {.name = "hubs_and_authorities",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "iterations", .type = "bigint", .default_value = "100"},
      {.name = "tolerance", .type = "double", .default_value = "1e-8"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "hub", .type = "double"},
               {.name = "authority", .type = "double"}},
   .weighted = true,
   .description = "The hub score and the authority score of the vertex (HITS)",
   .query = R"(
WITH RECURSIVE
total AS (
    SELECT CASE
        WHEN (iterations >= 0) IS NOT TRUE THEN error('iterations must not be negative')
        WHEN (tolerance >= 0) IS NOT TRUE THEN error('tolerance must not be negative')
        ELSE count(*)
    END AS n
    FROM vertex
),
link AS MATERIALIZED (
    SELECT src, dst, sum(weight) AS weight
    FROM (
        SELECT src, dst, CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END AS weight
        FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
    )
    GROUP BY src, dst
    HAVING sum(weight) > 0
),
step(v, hub, authority, change, iteration) USING KEY (v) AS (
    SELECT vertex.v, 1 / total.n::DOUBLE, 0::DOUBLE, 'Infinity'::DOUBLE, 0
    FROM vertex
    CROSS JOIN total
    UNION
    (
        WITH
        pointed AS (
            SELECT l.dst AS v, sum(s.hub * l.weight) AS score
            FROM step AS s
            JOIN link AS l ON l.src = s.v
            GROUP BY l.dst
        ),
        pointing AS (
            SELECT l.src AS v, sum(p.score * l.weight) AS score
            FROM pointed AS p
            JOIN link AS l ON l.dst = p.v
            GROUP BY l.src
        )
        SELECT v, hub, authority, abs(hub - previous), iteration
        FROM (
            SELECT
                s.v,
                coalesce(h.score / sum(h.score) OVER (), 0) AS hub,
                coalesce(a.score / sum(a.score) OVER (), 0) AS authority,
                s.hub AS previous,
                s.iteration + 1 AS iteration
            FROM step AS s
            LEFT JOIN pointing AS h ON h.v = s.v
            LEFT JOIN pointed AS a ON a.v = s.v
            WHERE s.iteration < iterations AND (SELECT sum(change) FROM step) >= tolerance
        )
    )
)
SELECT v, hub, authority FROM step
)"},
  {.name = "katz_centrality",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "attenuation", .type = "double", .default_value = "0.1"},
      {.name = "normalized", .type = "boolean", .default_value = "true"},
      {.name = "iterations", .type = "bigint", .default_value = "1000"},
      {.name = "tolerance", .type = "double", .default_value = "1e-6"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "score", .type = "double"}},
   .weighted = true,
   .description = "How many walks end at the vertex, long ones counting less",
   .query = R"(
WITH RECURSIVE
total AS (
    SELECT CASE
        WHEN isfinite(attenuation::DOUBLE) IS NOT TRUE THEN error('attenuation must be a finite number')
        WHEN (iterations >= 0) IS NOT TRUE THEN error('iterations must not be negative')
        WHEN (tolerance >= 0) IS NOT TRUE THEN error('tolerance must not be negative')
        ELSE count(*)
    END AS n
    FROM vertex
),
link AS MATERIALIZED (
    SELECT src, dst, sum(weight) AS weight
    FROM (
        SELECT src, dst, weight FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
    )
    GROUP BY src, dst
),
step(v, score, change, iteration) USING KEY (v) AS (
    SELECT vertex.v, 1::DOUBLE, 1::DOUBLE, 0 FROM vertex
    UNION
    SELECT s.v, s.score + r.change, r.change, r.iteration
    FROM (
        SELECT l.dst AS v, attenuation * sum(f.change * l.weight) AS change, max(f.iteration) + 1 AS iteration
        FROM step AS f
        JOIN link AS l ON l.src = f.v
        CROSS JOIN (SELECT sum(abs(change)) AS change FROM step) AS last
        WHERE f.iteration < iterations
            AND last.change >= (SELECT n FROM total) * tolerance
            AND last.change < 'Infinity'
        GROUP BY l.dst
    ) AS r
    JOIN recurring.step AS s ON s.v = r.v
),
last AS (
    SELECT sum(abs(change)) AS change, any_value(iteration) AS iteration
    FROM step
    WHERE iteration = (SELECT max(iteration) FROM step)
),
bound AS (
    SELECT 1 / max(weight) AS value
    FROM (SELECT sum(abs(weight)) AS weight FROM link GROUP BY dst)
    WHERE weight > 0
)
SELECT
    v,
    CASE
        WHEN last.change < total.n * tolerance OR last.iteration < iterations AND last.change < 'Infinity'
        THEN score / CASE WHEN normalized THEN sqrt(sum(score * score) OVER ()) ELSE 1 END
        ELSE error(
            'attenuation ' || attenuation || ' did not converge in ' || last.iteration
            || ' iterations, every value below ' || bound.value || ' converges'
        )
    END AS score
FROM step
CROSS JOIN total
CROSS JOIN last
CROSS JOIN bound
)"},
  {.name = "laplacian_centrality",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "normalized",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "score", .type = "double"}},
   .weighted = true,
   .description =
     "How much of the energy of the graph disappears with the vertex",
   .query = R"(
WITH
pair AS (
    SELECT src, dst, sum(weight) AS weight
    FROM (
        SELECT src, dst, weight FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge
    )
    WHERE src <> dst
    GROUP BY src, dst
),
degree AS (SELECT src AS v, sum(weight) AS weight FROM pair GROUP BY src),
energy AS (
    SELECT (SELECT sum(weight * weight) FROM degree) + (SELECT sum(weight * weight) FROM pair) AS total
),
lost AS (
    SELECT p.src AS v, sum(p.weight * (2 * d.weight + p.weight)) AS energy
    FROM pair AS p
    JOIN degree AS d ON d.v = p.dst
    GROUP BY p.src
)
SELECT
    vertex.v,
    coalesce(d.weight * d.weight + l.energy, 0) / CASE WHEN normalized THEN nullif(energy.total, 0) ELSE 1 END AS score
FROM vertex
CROSS JOIN energy
LEFT JOIN degree AS d ON d.v = vertex.v
LEFT JOIN lost AS l ON l.v = vertex.v
)"},
  {.name = "local_reaching_centrality",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "samples",
                   .type = "bigint",
                   .default_value = "NULL"},
                  {.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "score", .type = "double"}},
   .description = "The share of the other vertices that the vertex reaches",
   .query = R"(
WITH RECURSIVE
target AS (
    SELECT v, row_number() OVER (ORDER BY md5(seed || ':' || v), v) AS position
    FROM vertex
    QUALIFY samples IS NULL OR position <= samples
),
sample AS (
    SELECT
        CASE WHEN samples < 1 THEN error('samples must be at least 1') ELSE count(*) END AS n,
        repeat('0', (count(*) + 1)::INTEGER)::VARBIT AS nobody
    FROM target
),
link AS MATERIALIZED (SELECT DISTINCT src, dst FROM edge WHERE src <> dst),
reach(v, targets, reached) USING KEY (v) AS (
    SELECT
        vertex.v,
        CASE WHEN t.v IS NULL THEN sample.nobody ELSE set_bit(sample.nobody, t.position::INTEGER, 1) END,
        CASE WHEN t.v IS NULL THEN 0::BIGINT ELSE 1::BIGINT END
    FROM vertex
    CROSS JOIN sample
    LEFT JOIN target AS t ON t.v = vertex.v
    UNION
    SELECT v, targets, bit_count(targets)
    FROM (
        SELECT r.v, r.targets | n.targets AS targets, r.reached
        FROM (
            SELECT l.src AS v, bit_or(f.targets) AS targets
            FROM reach AS f
            JOIN link AS l ON l.dst = f.v
            GROUP BY l.src
        ) AS n
        JOIN recurring.reach AS r ON r.v = n.v
    )
    WHERE bit_count(targets) > reached
),
others AS (
    SELECT
        r.v,
        sample.n - CASE WHEN t.v IS NULL THEN 0 ELSE 1 END AS targets,
        r.reached - CASE WHEN t.v IS NULL THEN 0 ELSE 1 END AS reached
    FROM reach AS r
    CROSS JOIN sample
    LEFT JOIN target AS t ON t.v = r.v
)
SELECT v, CASE WHEN targets > 0 THEN reached / targets::DOUBLE END AS score
FROM others
)"},
  {.name = "pagerank",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "damping", .type = "double", .default_value = "0.85"},
      {.name = "iterations", .type = "bigint", .default_value = "100"},
      {.name = "tolerance", .type = "double", .default_value = "1e-6"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "rank", .type = "double"}},
   .weighted = true,
   .description =
     "The share of time a random walk along the edges spends on the vertex",
   .query = R"(
WITH RECURSIVE
total AS (
    SELECT CASE
        WHEN (damping BETWEEN 0 AND 1) IS NOT TRUE THEN error('damping must be between 0 and 1')
        WHEN (iterations >= 0) IS NOT TRUE THEN error('iterations must not be negative')
        WHEN (tolerance >= 0) IS NOT TRUE THEN error('tolerance must not be negative')
        ELSE count(*)
    END AS n
    FROM vertex
),
link AS MATERIALIZED (
    SELECT src, dst, weight / sum(weight) OVER (PARTITION BY src) AS share
    FROM (
        SELECT
            src,
            dst,
            sum(CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END) AS weight
        FROM (
            SELECT src, dst, weight FROM edge
            UNION ALL
            SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
        )
        GROUP BY src, dst
    )
    WHERE weight > 0
),
step(v, rank, change, iteration) USING KEY (v) AS (
    SELECT vertex.v, 1 / total.n::DOUBLE, 'Infinity'::DOUBLE, 0
    FROM vertex CROSS JOIN total
    UNION
    (
        WITH received AS (
            SELECT l.dst AS v, damping * sum(s.rank * l.share) AS rank
            FROM step AS s
            JOIN link AS l ON l.src = s.v
            GROUP BY l.dst
        )
        SELECT
            s.v,
            coalesce(r.rank, 0) + restart.rank / total.n,
            abs(coalesce(r.rank, 0) + restart.rank / total.n - s.rank),
            s.iteration + 1
        FROM step AS s
        CROSS JOIN total
        CROSS JOIN (SELECT 1 - coalesce(sum(rank), 0) AS rank FROM received) AS restart
        LEFT JOIN received AS r ON r.v = s.v
        WHERE s.iteration < iterations AND (SELECT sum(change) FROM step) >= tolerance
    )
)
SELECT v, rank FROM step
)"},
  {.name = "personalized_pagerank",
   .kind = GraphFunctionKind::VERTEX,
   .inputs = {{.name = "sources", .kind = GraphInputKind::CONDITION}},
   .parameters =
     {{.name = "damping", .type = "double", .default_value = "0.85"},
      {.name = "iterations", .type = "bigint", .default_value = "100"},
      {.name = "tolerance", .type = "double", .default_value = "1e-6"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "rank", .type = "double"}},
   .weighted = true,
   .description =
     "PageRank of a random walk that restarts at the given vertices",
   .query = R"(
WITH RECURSIVE
total AS (
    SELECT CASE
        WHEN (damping BETWEEN 0 AND 1) IS NOT TRUE THEN error('damping must be between 0 and 1')
        WHEN (iterations >= 0) IS NOT TRUE THEN error('iterations must not be negative')
        WHEN (tolerance >= 0) IS NOT TRUE THEN error('tolerance must not be negative')
        WHEN NOT bool_or(coalesce(sources, true)) THEN error('sources must hold for at least one vertex')
        ELSE count(*)
    END AS n
    FROM vertex
),
source AS (
    SELECT v, 1 / (count(*) OVER ())::DOUBLE AS share FROM vertex WHERE coalesce(sources, true)
),
link AS MATERIALIZED (
    SELECT src, dst, weight / sum(weight) OVER (PARTITION BY src) AS share
    FROM (
        SELECT
            src,
            dst,
            sum(CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END) AS weight
        FROM (
            SELECT src, dst, weight FROM edge
            UNION ALL
            SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
        )
        GROUP BY src, dst
    )
    WHERE weight > 0
),
step(v, rank, change, iteration) USING KEY (v) AS (
    SELECT v, share, 'Infinity'::DOUBLE, 0 FROM source
    UNION
    (
        WITH received AS (
            SELECT l.dst AS v, damping * sum(s.rank * l.share) AS rank
            FROM step AS s
            JOIN link AS l ON l.src = s.v
            GROUP BY l.dst
        )
        SELECT
            coalesce(r.v, source.v),
            coalesce(r.rank, 0) + coalesce(source.share, 0) * restart.rank,
            abs(coalesce(r.rank, 0) + coalesce(source.share, 0) * restart.rank - coalesce(s.rank, 0)),
            last.iteration + 1
        FROM received AS r
        FULL JOIN source ON source.v = r.v
        CROSS JOIN (SELECT 1 - coalesce(sum(rank), 0) AS rank FROM received) AS restart
        CROSS JOIN (SELECT max(iteration) AS iteration, sum(change) AS change FROM step) AS last
        LEFT JOIN step AS s ON s.v = coalesce(r.v, source.v)
        WHERE last.iteration < iterations AND last.change >= tolerance
    )
)
SELECT vertex.v, coalesce(step.rank, 0) AS rank
FROM vertex
CROSS JOIN total
LEFT JOIN step ON step.v = vertex.v
WHERE total.n > 0
)"},
  {.name = "vote_rank",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "vertices", .type = "bigint", .default_value = "NULL"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "rank", .type = "bigint"}},
   .description =
     "The order in which vertices are elected as the best spreaders",
   .query = R"(
WITH RECURSIVE
total AS (
    SELECT CASE
        WHEN vertices < 1 THEN error('vertices must be at least 1')
        ELSE count(*)
    END AS n
    FROM vertex
),
link AS MATERIALIZED (
    SELECT src, dst, sum(edges)::BIGINT AS edges
    FROM (
        SELECT src, dst, 1 AS edges FROM edge
        UNION ALL
        SELECT dst, src, 1 FROM edge WHERE NOT directed
        UNION ALL
        SELECT v, v, 0 FROM vertex
    )
    GROUP BY src, dst
),
step(v, ability, votes, iteration) USING KEY (v) AS (
    SELECT vertex.v, (SELECT sum(edges) FROM link)::BIGINT, NULL::BIGINT, 0 FROM vertex
    UNION
    (
        WITH
        candidate AS (
            SELECT c.v, c.votes, c.voters, row_number() OVER (ORDER BY c.votes DESC, c.v) AS place
            FROM (
                SELECT l.src AS v, sum(s.ability * l.edges)::BIGINT AS votes, count(*) AS voters
                FROM step AS s
                JOIN link AS l ON l.dst = s.v
                WHERE s.ability > 0
                GROUP BY l.src
            ) AS c
            JOIN step AS s ON s.v = c.v
            WHERE s.votes IS NULL AND c.votes > 0
        ),
        nominated AS (
            SELECT place, count(*) AS voters
            FROM (
                SELECT l.dst, min(c.place) AS place
                FROM candidate AS c
                JOIN link AS l ON l.src = c.v
                JOIN step AS s ON s.v = l.dst
                WHERE s.ability > 0
                GROUP BY l.dst
            )
            GROUP BY place
        ),
        elected AS (
            SELECT c.v, c.votes
            FROM candidate AS c
            JOIN nominated AS n ON n.place = c.place AND n.voters = c.voters
        ),
        weakened AS (
            SELECT l.dst AS v, sum(l.edges) AS edges
            FROM elected AS e
            JOIN link AS l ON l.src = e.v
            GROUP BY l.dst
        )
        SELECT
            s.v,
            CASE WHEN e.v IS NULL THEN greatest(s.ability - coalesce(w.edges, 0) * (SELECT n FROM total), 0) ELSE 0 END::BIGINT,
            e.votes,
            s.iteration + 1
        FROM step AS s
        LEFT JOIN elected AS e ON e.v = s.v
        LEFT JOIN weakened AS w ON w.v = s.v
        WHERE s.votes IS NULL
            AND EXISTS (SELECT 1 FROM elected)
            AND (vertices IS NULL OR s.iteration < vertices)
    )
)
SELECT v, CASE WHEN votes IS NOT NULL AND (vertices IS NULL OR position <= vertices) THEN position END AS rank
FROM (
    SELECT v, votes, row_number() OVER (ORDER BY votes DESC NULLS LAST, v) AS position FROM step
)
CROSS JOIN total
)"},
};

}  // namespace

void RegisterCentrality(BuiltinFunctions& builtins) {
  for (const auto& function : kCentrality) {
    builtins.AddGraphFunction(function);
  }
}

}  // namespace duckdb
