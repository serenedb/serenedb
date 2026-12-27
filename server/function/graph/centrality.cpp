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
