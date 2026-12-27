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

constexpr GraphFunction kGraphPaths[] = {
  {.name = "all_pairs_shortest_paths",
   .kind = GraphFunctionKind::PAIR,
   .parameters =
     {{.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "max_distance", .type = "double", .default_value = "NULL"}},
   .results = {{.name = "source", .type = "vertex", .column = "src"},
               {.name = "target", .type = "vertex", .column = "dst"},
               {.name = "distance", .type = "double"}},
   .weighted = true,
   .description = "The length of the shortest path for every pair of vertices",
   .query = R"(
WITH RECURSIVE
link AS MATERIALIZED (
    SELECT src, dst, min(weight) AS weight
    FROM (
        SELECT src, dst, weight FROM edge
        UNION ALL
        SELECT dst, src, weight FROM edge WHERE NOT directed
    ) AS l
    GROUP BY src, dst
),
bound AS (
    SELECT CASE
        WHEN min(weight) = '-Infinity' THEN error('edge weights must not be -Infinity')
        WHEN min(weight) >= 0 THEN max_distance END AS distance
    FROM edge
),
found(src, dst, distance) USING KEY (src, dst, min(distance)) AS (
    SELECT v, v, 0::DOUBLE FROM vertex
    UNION
    SELECT f.src, l.dst, min(f.distance + l.weight)
    FROM found AS f
    JOIN link AS l ON l.src = f.dst
    CROSS JOIN bound
    WHERE (bound.distance IS NULL OR f.distance + l.weight <= bound.distance)
        AND CASE WHEN f.src = f.dst AND f.distance < 0 THEN error('the graph has a negative cycle') ELSE true END
    GROUP BY f.src, l.dst
)
SELECT src, dst, distance FROM found WHERE max_distance IS NULL OR distance <= max_distance
)"},
  {.name = "distance_measures",
   .kind = GraphFunctionKind::GRAPH,
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "diameter", .type = "bigint"},
               {.name = "radius", .type = "bigint"},
               {.name = "average_distance", .type = "double"},
               {.name = "connected", .type = "boolean"}},
   .description =
     "The diameter, the radius and the average distance of the graph",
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
    max(farthest) AS diameter, min(farthest) AS radius, sum(total)::DOUBLE / nullif(sum(reachable), 0) AS average_distance,
    bool_and(reachable = (SELECT count(*) FROM vertex) - 1) AS connected
FROM (
    SELECT max(distance) AS farthest, sum(reached) - 1 AS reachable, sum(total) AS total
    FROM part
    WHERE block >= 0
    GROUP BY v
) AS seen
)"},
  {.name = "k_shortest_paths",
   .kind = GraphFunctionKind::PATH,
   .inputs = {{.name = "source", .kind = GraphInputKind::REQUIRED_CONDITION},
              {.name = "target", .kind = GraphInputKind::REQUIRED_CONDITION}},
   .parameters = {{.name = "k", .type = "bigint"},
                  {.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "path", .type = "bigint"},
               {.name = "position", .type = "bigint"},
               {.name = "vertex", .type = "vertex", .column = "v"},
               {.name = "edge", .type = "edge", .column = "e"},
               {.name = "distance", .type = "double"}},
   .weighted = true,
   .description =
     "The k shortest paths between two vertices, one row per vertex",
   .query = R"(
WITH RECURSIVE
ends AS MATERIALIZED (
    SELECT
        CASE
            WHEN count(*) FILTER (WHERE source) <> 1 THEN error('source must hold for exactly one vertex')
            WHEN count(*) FILTER (WHERE target) <> 1 THEN error('target must hold for exactly one vertex')
            WHEN (k >= 1) IS NOT TRUE THEN error('k must be at least 1')
            WHEN EXISTS (SELECT 1 FROM edge WHERE weight < 0) THEN error('edge weights must not be negative')
            ELSE true
        END AS valid,
        min(v) FILTER (WHERE source) AS source,
        min(v) FILTER (WHERE target) AS target
    FROM vertex
),
link AS MATERIALIZED (
    SELECT e, src, dst, weight FROM edge WHERE src <> dst
    UNION ALL
    SELECT e, dst, src, weight FROM edge WHERE NOT directed AND src <> dst
),
remaining(v, distance) USING KEY (v, min(distance)) AS (
    SELECT target, 0::DOUBLE FROM ends WHERE valid
    UNION
    SELECT l.src, r.distance + l.weight
    FROM remaining AS r
    JOIN link AS l ON l.dst = r.v
),
onward AS MATERIALIZED (
    SELECT l.e, l.src, l.dst, l.weight, l.weight + b.distance - a.distance AS detour
    FROM link AS l
    JOIN remaining AS a ON a.v = l.src
    JOIN remaining AS b ON b.v = l.dst
),
route(origin, shared, steps, banned, detour, state) USING KEY (origin, shared) AS (
    SELECT 0::BIGINT, 0::BIGINT, [{'e': NULL::BIGINT, 'v': v, 'distance': 0::DOUBLE, 'detour': 0::DOUBLE}], []::BIGINT[], 0::DOUBLE, 'waiting'
    FROM remaining
    JOIN ends ON v = source
    UNION ALL
    SELECT * FROM (
        WITH RECURSIVE
        known AS MATERIALIZED (SELECT * FROM recurring.route),
        horizon AS MATERIALIZED (
            SELECT enough, CASE WHEN enough THEN list_sort(detours)[k] ELSE 2 * nearest END AS detour
            FROM (
                SELECT
                    count(*) FILTER (WHERE state <> 'waiting') >= k AS enough,
                    list(detour) FILTER (WHERE state <> 'waiting') AS detours,
                    min(detour) FILTER (WHERE state = 'waiting') AS nearest
                FROM known
            ) AS summary
        ),
        best AS MATERIALIZED (
            SELECT *, splits + row_number() OVER (ORDER BY place) AS number
            FROM (
                SELECT
                    *, count(*) FILTER (WHERE state = 'split') OVER () AS splits,
                    row_number() OVER (ORDER BY steps[-1].distance, len(steps), list_reverse(steps)) AS place
                FROM known
                WHERE state <> 'waiting'
            ) AS ranked
            WHERE state = 'found' AND place < k
        ),
        batch AS MATERIALIZED (
            SELECT r.* FROM known AS r JOIN horizon AS h ON r.detour <= h.detour WHERE r.state = 'waiting'
        ),
        near AS MATERIALIZED (
            SELECT o.*, h.detour AS horizon FROM onward AS o JOIN horizon AS h ON o.detour <= h.detour
        ),
        search(origin, shared, v, path) USING KEY (origin, shared, v, min(path)) AS (
            SELECT
                b.origin, b.shared, t.step.v,
                {'detour': t.step.detour, 'length': t.i - 1, 'e': t.step.e, 'previous': b.steps[t.i - 1].v, 'distance': t.step.distance}
            FROM batch AS b
            CROSS JOIN unnest(b.steps) WITH ORDINALITY AS t(step, i)
            UNION
            SELECT
                s.origin, s.shared, n.dst,
                {
                    'detour': s.path.detour + n.detour, 'length': s.path.length + 1, 'e': n.e, 'previous': s.v,
                    'distance': s.path.distance + n.weight
                }
            FROM search AS s
            JOIN batch AS b ON b.origin = s.origin AND b.shared = s.shared
            JOIN near AS n ON n.src = s.v
            JOIN ends ON s.v <> ends.target
            WHERE s.path.length >= s.shared AND s.path.detour + n.detour <= n.horizon
                AND NOT list_contains(b.banned, n.e)
        ),
        walk(origin, shared, v, path) AS (
            SELECT origin, shared, v, path FROM search JOIN ends ON v = target
            UNION ALL
            SELECT s.origin, s.shared, s.v, s.path
            FROM walk AS w
            JOIN search AS s ON s.origin = w.origin AND s.shared = w.shared AND s.v = w.path.previous
        ),
        found AS (
            SELECT
                origin, shared, max(path.detour) AS detour,
                list({'e': path.e, 'v': v, 'distance': path.distance, 'detour': path.detour} ORDER BY path.length) AS steps
            FROM walk
            GROUP BY origin, shared
        ),
        beyond AS (
            SELECT s.origin, s.shared, min(s.path.detour + o.detour) AS detour
            FROM search AS s
            JOIN onward AS o ON o.src = s.v
            CROSS JOIN horizon AS h
            WHERE NOT h.enough AND s.path.length >= s.shared AND s.path.detour + o.detour > h.detour
            GROUP BY s.origin, s.shared
        )
        SELECT origin, shared, steps, banned, detour, 'split' FROM best
        UNION ALL
        SELECT
            b.number, t.i, b.steps[:t.i + 1],
            CASE WHEN t.i = b.shared THEN list_append(b.banned, b.steps[t.i + 2].e) ELSE [b.steps[t.i + 2].e] END,
            b.detour, 'waiting'
        FROM best AS b
        CROSS JOIN range(b.shared, len(b.steps) - 1) AS t(i)
        UNION ALL
        SELECT
            b.origin, b.shared, coalesce(f.steps, b.steps), b.banned, coalesce(f.detour, y.detour),
            CASE WHEN f.steps IS NULL THEN 'waiting' ELSE 'found' END
        FROM batch AS b
        LEFT JOIN found AS f ON f.origin = b.origin AND f.shared = b.shared
        LEFT JOIN beyond AS y ON y.origin = b.origin AND y.shared = b.shared
    ) AS step
),
ranked AS (
    SELECT steps, row_number() OVER (ORDER BY steps[-1].distance, len(steps), list_reverse(steps)) AS path
    FROM route
    WHERE state <> 'waiting'
)
SELECT r.path, t.i - 1 AS position, t.step.v AS v, t.step.e AS e, t.step.distance AS distance
FROM ranked AS r
CROSS JOIN unnest(r.steps) WITH ORDINALITY AS t(step, i)
WHERE r.path <= k
)"},
  {.name = "minimum_spanning_forest",
   .kind = GraphFunctionKind::EDGE,
   .results = {{.name = "in_forest", .type = "boolean"}},
   .weighted = true,
   .description = "Whether the edge belongs to the minimum spanning forest",
   .query = R"(
WITH RECURSIVE
ranked AS MATERIALIZED (SELECT e, src, dst, row_number() OVER (ORDER BY weight, e) AS rank FROM edge),
contracted(rank, v, other, chosen) USING KEY (rank) AS (
    SELECT min(rank), least(src, dst) AS a, greatest(src, dst) AS b, false FROM ranked WHERE src <> dst GROUP BY a, b
    UNION ALL
    (
        WITH RECURSIVE
        neighbour AS (
            SELECT v, other, rank FROM contracted WHERE NOT chosen
            UNION ALL
            SELECT other, v, rank FROM contracted WHERE NOT chosen
        ),
        lightest AS MATERIALIZED (SELECT v, arg_min(other, rank) AS other, min(rank) AS rank FROM neighbour GROUP BY v),
        root(v, parent) USING KEY (v) AS (
            SELECT x.v, CASE WHEN x.rank = y.rank AND x.v < y.v THEN x.v ELSE x.other END
            FROM lightest AS x JOIN lightest AS y ON y.v = x.other
            UNION
            SELECT r.v, p.parent FROM root AS r JOIN recurring.root AS p ON p.v = r.parent
        )
        SELECT rank, NULL, NULL, true FROM lightest
        UNION ALL
        SELECT min(c.rank), least(x.parent, y.parent) AS a, greatest(x.parent, y.parent) AS b, false
        FROM contracted AS c JOIN root AS x ON x.v = c.v JOIN root AS y ON y.v = c.other
        WHERE NOT c.chosen
        GROUP BY a, b
        HAVING a < b
    )
)
SELECT r.e, coalesce(c.chosen, false) AS in_forest
FROM ranked AS r LEFT JOIN contracted AS c ON c.rank = r.rank
)"},
  {.name = "shortest_paths",
   .kind = GraphFunctionKind::VERTEX,
   .inputs = {{.name = "sources", .kind = GraphInputKind::REQUIRED_CONDITION}},
   .parameters =
     {{.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "max_distance", .type = "double", .default_value = "NULL"}},
   .results = {{.name = "distance", .type = "double"},
               {.name = "previous_vertex",
                .type = "vertex",
                .column = "previous"},
               {.name = "previous_edge", .type = "edge", .column = "edge"}},
   .weighted = true,
   .description =
     "The shortest path to the vertex from the nearest of the given vertices",
   .query = R"(
WITH RECURSIVE
link AS (
    SELECT e, src, dst, weight FROM edge
    UNION ALL
    SELECT e, dst, src, weight FROM edge WHERE NOT directed AND src <> dst
),
sign AS (
    SELECT CASE
        WHEN min(weight) = '-Infinity' THEN error('edge weights must not be -Infinity')
        ELSE coalesce(min(weight) < 0, false) END AS negative
    FROM edge
),
near(v, distance) USING KEY (v, min(distance)) AS (
    SELECT v, 0::DOUBLE FROM vertex CROSS JOIN sign WHERE sources AND NOT negative
    UNION
    SELECT l.dst, min(n.distance + l.weight)
    FROM near AS n
    JOIN link AS l ON l.src = n.v
    WHERE max_distance IS NULL OR n.distance + l.weight <= max_distance
    GROUP BY l.dst
),
signed(v, path) USING KEY (v, min(path)) AS (
    SELECT v, {'distance': 0::DOUBLE, 'edges': 0::BIGINT, 'milestone': NULL::BIGINT}
    FROM vertex
    CROSS JOIN sign
    WHERE sources AND negative
    UNION
    SELECT
        l.dst,
        {
            'distance': s.path.distance + l.weight,
            'edges': s.path.edges + 1,
            'milestone': CASE WHEN s.path.edges & (s.path.edges + 1) = 0 THEN l.dst ELSE s.path.milestone END
        }
    FROM signed AS s
    JOIN link AS l ON l.src = s.v
    WHERE CASE WHEN s.path.edges >= (SELECT count(*) FROM vertex)
                    OR (s.path.milestone = s.v AND s.path.edges & (s.path.edges - 1) <> 0)
               THEN error('the sources reach a negative cycle') ELSE true END
),
reached AS (
    SELECT v, distance FROM near
    UNION ALL
    SELECT v, path.distance FROM signed
),
tight AS (
    SELECT l.e, l.src, l.dst
    FROM link AS l
    JOIN reached AS a ON a.v = l.src
    JOIN reached AS b ON b.v = l.dst
    WHERE a.distance + l.weight = b.distance
),
route(v, previous, edge) USING KEY (v) AS (
    SELECT r.v, NULL::BIGINT, NULL::BIGINT
    FROM reached AS r
    JOIN vertex ON vertex.v = r.v
    WHERE vertex.sources AND r.distance = 0
    UNION
    SELECT t.dst, arg_min(t.src, t.e), min(t.e)
    FROM route AS r
    JOIN tight AS t ON t.src = r.v
    WHERE NOT EXISTS (SELECT 1 FROM recurring.route AS k WHERE k.v = t.dst)
    GROUP BY t.dst
)
SELECT vertex.v, r.distance, route.previous, route.edge
FROM vertex
LEFT JOIN reached AS r ON r.v = vertex.v AND (max_distance IS NULL OR r.distance <= max_distance)
LEFT JOIN route ON route.v = r.v
)"},
};

}  // namespace

void RegisterGraphPaths(BuiltinFunctions& builtins) {
  for (const auto& function : kGraphPaths) {
    builtins.AddGraphFunction(function);
  }
}

}  // namespace duckdb
