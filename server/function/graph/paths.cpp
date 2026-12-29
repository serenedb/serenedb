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
  {.name = "longest_path",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "distance", .type = "double"},
               {.name = "previous_vertex",
                .type = "vertex",
                .column = "previous"},
               {.name = "previous_edge", .type = "edge", .column = "edge"}},
   .weighted = true,
   .description = "The longest path that ends at the vertex",
   .query = R"(
WITH RECURSIVE
waiting(v, incoming, distance) USING KEY (v, sum(incoming), max(distance)) AS (
    SELECT vertex.v, count(e.dst), 0::DOUBLE
    FROM vertex LEFT JOIN edge AS e ON e.dst = vertex.v
    GROUP BY vertex.v
    UNION
    SELECT e.dst, -1, w.distance + e.weight
    FROM waiting AS w JOIN edge AS e ON e.src = w.v
    WHERE w.incoming = 0
),
last AS (
    SELECT e.dst AS v, arg_min(e.src, e.e) AS previous, min(e.e) AS edge
    FROM edge AS e JOIN waiting AS s ON s.v = e.src JOIN waiting AS d ON d.v = e.dst
    WHERE d.incoming = 0 AND s.distance + e.weight = d.distance
    GROUP BY e.dst
)
SELECT w.v, CASE WHEN w.incoming = 0 THEN w.distance END AS distance, l.previous, l.edge
FROM waiting AS w LEFT JOIN last AS l ON l.v = w.v
)"},
  {.name = "maximum_flow",
   .kind = GraphFunctionKind::EDGE,
   .inputs = {{.name = "source", .kind = GraphInputKind::REQUIRED_CONDITION},
              {.name = "target", .kind = GraphInputKind::REQUIRED_CONDITION}},
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "flow", .type = "double"}},
   .weighted = true,
   .description =
     "The flow over the edge in the largest flow between two vertices",
   .query = R"(
WITH RECURSIVE
ends AS MATERIALIZED (
    SELECT
        CASE
            WHEN count(*) FILTER (WHERE source) <> 1 THEN error('source must hold for exactly one vertex')
            WHEN count(*) FILTER (WHERE target) <> 1 THEN error('target must hold for exactly one vertex')
            WHEN bool_or(source AND target) THEN error('source and target must be different vertices')
            WHEN EXISTS (SELECT 1 FROM edge WHERE weight < 0) THEN error('edge weights must not be negative')
            ELSE true
        END AS valid,
        min(v) FILTER (WHERE source) AS source,
        min(v) FILTER (WHERE target) AS target
    FROM vertex
),
pipe(e, src, dst, capacity, flow) USING KEY (e) AS (
    SELECT e, src, dst, weight, 0::DOUBLE FROM edge WHERE src <> dst AND weight > 0
    UNION
    SELECT * FROM (
        WITH RECURSIVE
        known AS MATERIALIZED (SELECT * FROM recurring.pipe),
        arc AS MATERIALIZED (
            SELECT e, 1 AS sign, src AS a, dst AS b, capacity - flow AS room
            FROM known
            WHERE flow < capacity * (1 - 1e-14)
            UNION ALL
            SELECT e, -1, dst, src, CASE WHEN directed THEN flow ELSE capacity + flow END
            FROM known
            WHERE CASE WHEN directed THEN flow > 0 ELSE -flow < capacity * (1 - 1e-14) END
        ),
        near(v, level, room) USING KEY (v) AS (
            SELECT target, 0, 'Infinity'::DOUBLE FROM ends WHERE valid
            UNION
            SELECT arc.a, min(n.level) + 1, sum(least(arc.room, n.room))
            FROM near AS n
            JOIN arc ON arc.b = n.v
            LEFT JOIN recurring.near AS r ON r.v = arc.a
            WHERE r.v IS NULL AND NOT EXISTS (SELECT 1 FROM near AS s JOIN ends ON ends.source = s.v)
            GROUP BY arc.a
        ),
        down AS MATERIALIZED (
            SELECT arc.e, arc.sign, arc.a, arc.b, least(arc.room, w.room) AS room
            FROM arc
            JOIN near AS u ON u.v = arc.a
            JOIN near AS w ON w.v = arc.b AND w.level = u.level - 1
            CROSS JOIN ends
            JOIN near AS s ON s.v = ends.source
            WHERE CASE WHEN s.v = ends.source AND s.room = 'Infinity' THEN error('the flow from source to target has no limit') ELSE true END
        ),
        pushed(e, sign, a, b, amount) AS (
            SELECT e, sign, a, b, room FROM down JOIN ends ON a = source
            UNION ALL
            SELECT e, sign, a, b, least(room, have - used)
            FROM (
                SELECT
                    d.e, d.sign, d.a, d.b, d.room, i.amount AS have,
                    coalesce(sum(d.room) OVER (PARTITION BY d.a ORDER BY d.e, d.sign ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS used
                FROM (SELECT b AS v, sum(amount) AS amount FROM pushed GROUP BY b) AS i
                JOIN down AS d ON d.a = i.v
            ) AS offer
            WHERE used < have
        ),
        kept(e, sign, a, b, amount) AS (
            SELECT e, sign, a, b, amount FROM pushed JOIN ends ON b = target
            UNION ALL
            SELECT e, sign, a, b, least(amount, need - used)
            FROM (
                SELECT
                    p.e, p.sign, p.a, p.b, p.amount, o.amount AS need,
                    coalesce(sum(p.amount) OVER (PARTITION BY p.b ORDER BY p.e, p.sign ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS used
                FROM (SELECT a AS v, sum(amount) AS amount FROM kept GROUP BY a) AS o
                JOIN pushed AS p ON p.b = o.v
            ) AS supply
            WHERE used < need
        )
        SELECT p.e, p.src, p.dst, p.capacity, p.flow + k.change
        FROM (SELECT e, sum(sign * amount) AS change FROM kept GROUP BY e) AS k
        JOIN recurring.pipe AS p ON p.e = k.e
    ) AS phase
)
SELECT edge.e, coalesce(p.flow, 0) AS flow
FROM edge
CROSS JOIN ends
LEFT JOIN pipe AS p ON p.e = edge.e
WHERE ends.valid
)"},
  {.name = "minimum_cut",
   .kind = GraphFunctionKind::VERTEX,
   .inputs = {{.name = "source", .kind = GraphInputKind::REQUIRED_CONDITION},
              {.name = "target", .kind = GraphInputKind::REQUIRED_CONDITION}},
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "source_side", .type = "boolean"}},
   .weighted = true,
   .description = "Whether the vertex is on the side of the source in the "
                  "cheapest cut between two vertices",
   .query = R"(
WITH RECURSIVE
ends AS MATERIALIZED (
    SELECT
        CASE
            WHEN count(*) FILTER (WHERE source) <> 1 THEN error('source must hold for exactly one vertex')
            WHEN count(*) FILTER (WHERE target) <> 1 THEN error('target must hold for exactly one vertex')
            WHEN bool_or(source AND target) THEN error('source and target must be different vertices')
            WHEN EXISTS (SELECT 1 FROM edge WHERE weight < 0) THEN error('edge weights must not be negative')
            ELSE true
        END AS valid,
        min(v) FILTER (WHERE source) AS source,
        min(v) FILTER (WHERE target) AS target
    FROM vertex
),
pipe(e, src, dst, capacity, flow) USING KEY (e) AS (
    SELECT e, src, dst, weight, 0::DOUBLE FROM edge WHERE src <> dst AND weight > 0
    UNION
    SELECT * FROM (
        WITH RECURSIVE
        known AS MATERIALIZED (SELECT * FROM recurring.pipe),
        arc AS MATERIALIZED (
            SELECT e, 1 AS sign, src AS a, dst AS b, capacity - flow AS room
            FROM known
            WHERE flow < capacity * (1 - 1e-14)
            UNION ALL
            SELECT e, -1, dst, src, CASE WHEN directed THEN flow ELSE capacity + flow END
            FROM known
            WHERE CASE WHEN directed THEN flow > 0 ELSE -flow < capacity * (1 - 1e-14) END
        ),
        near(v, level, room) USING KEY (v) AS (
            SELECT target, 0, 'Infinity'::DOUBLE FROM ends WHERE valid
            UNION
            SELECT arc.a, min(n.level) + 1, sum(least(arc.room, n.room))
            FROM near AS n
            JOIN arc ON arc.b = n.v
            LEFT JOIN recurring.near AS r ON r.v = arc.a
            WHERE r.v IS NULL AND NOT EXISTS (SELECT 1 FROM near AS s JOIN ends ON ends.source = s.v)
            GROUP BY arc.a
        ),
        down AS MATERIALIZED (
            SELECT arc.e, arc.sign, arc.a, arc.b, least(arc.room, w.room) AS room
            FROM arc
            JOIN near AS u ON u.v = arc.a
            JOIN near AS w ON w.v = arc.b AND w.level = u.level - 1
            CROSS JOIN ends
            JOIN near AS s ON s.v = ends.source
            WHERE CASE WHEN s.v = ends.source AND s.room = 'Infinity' THEN error('the flow from source to target has no limit') ELSE true END
        ),
        pushed(e, sign, a, b, amount) AS (
            SELECT e, sign, a, b, room FROM down JOIN ends ON a = source
            UNION ALL
            SELECT e, sign, a, b, least(room, have - used)
            FROM (
                SELECT
                    d.e, d.sign, d.a, d.b, d.room, i.amount AS have,
                    coalesce(sum(d.room) OVER (PARTITION BY d.a ORDER BY d.e, d.sign ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS used
                FROM (SELECT b AS v, sum(amount) AS amount FROM pushed GROUP BY b) AS i
                JOIN down AS d ON d.a = i.v
            ) AS offer
            WHERE used < have
        ),
        kept(e, sign, a, b, amount) AS (
            SELECT e, sign, a, b, amount FROM pushed JOIN ends ON b = target
            UNION ALL
            SELECT e, sign, a, b, least(amount, need - used)
            FROM (
                SELECT
                    p.e, p.sign, p.a, p.b, p.amount, o.amount AS need,
                    coalesce(sum(p.amount) OVER (PARTITION BY p.b ORDER BY p.e, p.sign ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS used
                FROM (SELECT a AS v, sum(amount) AS amount FROM kept GROUP BY a) AS o
                JOIN pushed AS p ON p.b = o.v
            ) AS supply
            WHERE used < need
        )
        SELECT p.e, p.src, p.dst, p.capacity, p.flow + k.change
        FROM (SELECT e, sum(sign * amount) AS change FROM kept GROUP BY e) AS k
        JOIN recurring.pipe AS p ON p.e = k.e
    ) AS phase
),
arc AS MATERIALIZED (
    SELECT src AS a, dst AS b FROM pipe WHERE flow < capacity * (1 - 1e-14)
    UNION ALL
    SELECT dst, src FROM pipe WHERE CASE WHEN directed THEN flow > 0 ELSE -flow < capacity * (1 - 1e-14) END
),
open(v) AS (
    SELECT target FROM ends WHERE valid
    UNION
    SELECT arc.a FROM open AS o JOIN arc ON arc.b = o.v
)
SELECT vertex.v, o.v IS NULL AS source_side
FROM vertex
CROSS JOIN ends
LEFT JOIN open AS o ON o.v = vertex.v
WHERE ends.valid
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
  {.name = "negative_cycle",
   .kind = GraphFunctionKind::EDGE,
   .results = {{.name = "position", .type = "bigint"}},
   .weighted = true,
   .description =
     "The place of the edge in a cycle whose weights add up to less than 0",
   .query = R"(
WITH RECURSIVE
checked AS (
    SELECT CASE WHEN min(weight) = '-Infinity' THEN error('edge weights must not be -Infinity') ELSE true END AS valid FROM edge
),
found(v, path) USING KEY (v, min(path)) AS (
    SELECT v, {'distance': 0::DOUBLE, 'edges': 0::BIGINT, 'milestone': NULL::BIGINT}
    FROM vertex
    CROSS JOIN checked
    WHERE checked.valid
    UNION
    SELECT
        edge.dst,
        {
            'distance': f.path.distance + edge.weight,
            'edges': f.path.edges + 1,
            'milestone': CASE WHEN f.path.edges & (f.path.edges + 1) = 0 THEN edge.dst ELSE f.path.milestone END
        }
    FROM found AS f
    JOIN edge ON edge.src = f.v
    WHERE NOT EXISTS (
        SELECT 1
        FROM found AS c
        WHERE c.path.edges >= (SELECT count(*) FROM vertex) OR (c.path.milestone = c.v AND c.path.edges & (c.path.edges - 1) <> 0)
    )
),
behind AS (
    SELECT coalesce(min(v) FILTER (WHERE path.milestone = v AND path.edges & (path.edges - 1) <> 0), min(v)) AS v
    FROM found
    WHERE path.edges >= (SELECT count(*) FROM vertex) OR (path.milestone = v AND path.edges & (path.edges - 1) <> 0)
),
trail(v, path) USING KEY (v, min(path)) AS (
    SELECT v, {'distance': 0::DOUBLE, 'vertices': [v], 'edges': []::BIGINT[]} FROM behind WHERE v IS NOT NULL
    UNION
    SELECT
        edge.src,
        {
            'distance': t.path.distance + edge.weight,
            'vertices': list_append(t.path.vertices, edge.src),
            'edges': list_append(t.path.edges, edge.e)
        }
    FROM trail AS t
    JOIN edge ON edge.dst = t.v
    WHERE NOT EXISTS (SELECT 1 FROM trail AS c WHERE list_position(c.path.vertices, c.v) < len(c.path.vertices))
),
cycle AS (
    SELECT list_reverse(path.edges[list_position(path.vertices, v):]) AS edges
    FROM trail
    WHERE list_position(path.vertices, v) < len(path.vertices)
    ORDER BY v
    LIMIT 1
)
SELECT edge.e, c.position
FROM edge
LEFT JOIN (SELECT unnest(edges) AS e, generate_subscripts(edges, 1)::BIGINT AS position FROM cycle) AS c ON c.e = edge.e
)"},
  {.name = "random_walks",
   .kind = GraphFunctionKind::PATH,
   .inputs = {{.name = "sources", .kind = GraphInputKind::CONDITION}},
   .parameters =
     {{.name = "walks_per_vertex", .type = "bigint", .default_value = "10"},
      {.name = "steps", .type = "bigint", .default_value = "80"},
      {.name = "return_factor", .type = "double", .default_value = "1.0"},
      {.name = "in_out_factor", .type = "double", .default_value = "1.0"},
      {.name = "directed", .type = "boolean", .default_value = "true"},
      {.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "walk", .type = "bigint"},
               {.name = "position", .type = "bigint"},
               {.name = "vertex", .type = "vertex", .column = "v"}},
   .weighted = true,
   .description = "Random walks along the edges, one row per vertex",
   .query = R"(
WITH RECURSIVE
setting AS (
    SELECT
        CASE
            WHEN (walks_per_vertex >= 1) IS NOT TRUE THEN error('walks_per_vertex must be at least 1')
            WHEN (steps >= 1) IS NOT TRUE THEN error('steps must be at least 1')
            WHEN (return_factor > 0) IS NOT TRUE THEN error('return_factor must be more than 0')
            WHEN (in_out_factor > 0) IS NOT TRUE THEN error('in_out_factor must be more than 0')
            ELSE walks_per_vertex
        END::BIGINT AS walks,
        1 / nullif(return_factor::DOUBLE, 0) AS back,
        1 / nullif(in_out_factor::DOUBLE, 0) AS away,
        greatest(1, 1 / nullif(in_out_factor::DOUBLE, 0)) AS most
),
source AS (
    SELECT v FROM vertex WHERE coalesce(sources, true)
),
link AS (
    SELECT src, dst, CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END AS weight
    FROM edge
    UNION ALL
    SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
),
span AS (
    SELECT src, dst, stop - share AS start, stop, total, (total + degree - 1) // degree AS width
    FROM (
        SELECT
            src,
            dst,
            share,
            sum(share) OVER (PARTITION BY src ORDER BY dst, share ROWS UNBOUNDED PRECEDING)::BIGINT AS stop,
            sum(share) OVER (PARTITION BY src)::BIGINT AS total,
            count(*) OVER (PARTITION BY src) AS degree
        FROM (
            SELECT src, dst, greatest(1, weight / max(weight) OVER (PARTITION BY src) * 4294967296)::BIGINT AS share
            FROM link
            WHERE weight > 0
        )
    )
),
leaving AS (
    SELECT src AS v, any_value(total) AS total, any_value(width) AS width FROM span GROUP BY src
),
neighbor AS (
    SELECT src, dst, min(start) AS start, sum(stop - start)::BIGINT AS share FROM span GROUP BY src, dst
),
guide AS (
    SELECT
        s.src,
        s.bucket,
        s.start,
        s.stop,
        struct_pack(v := s.dst, total := l.total, width := l.width, back_start := n.start, back_share := n.share) AS target
    FROM (
        SELECT src, dst, start, stop, unnest(generate_series(start // width, (stop - 1) // width)) AS bucket FROM span
    ) AS s
    LEFT JOIN leaving AS l ON l.v = s.dst
    LEFT JOIN neighbor AS n
        ON (return_factor <> 1 OR in_out_factor <> 1) AND n.src = s.dst AND n.dst = s.src
),
walker(walk, key, attempt, position, previous, place, arrived) AS (
    SELECT
        s.rank * walks + number,
        hash(seed::BIGINT, s.v, number),
        0::BIGINT,
        0::BIGINT,
        NULL::BIGINT,
        struct_pack(v := s.v, total := l.total, width := l.width, back_start := NULL::BIGINT, back_share := NULL::BIGINT),
        true
    FROM (SELECT v, row_number() OVER (ORDER BY v) - 1 AS rank FROM source) AS s
    CROSS JOIN setting
    CROSS JOIN generate_series(1, (SELECT walks FROM setting)) AS n(number)
    LEFT JOIN leaving AS l ON l.v = s.v
    UNION ALL
    (
        WITH
        drawn AS (
            SELECT
                walk,
                key,
                attempt + 1 AS attempt,
                position,
                previous,
                place,
                back,
                away,
                most,
                coalesce(place.back_share, 0) AS back_share,
                place.total - back_share AS onward_share,
                (hash(hash(key, attempt + 1)) >> 11)::DOUBLE / 9007199254740992
                    * (back_share * back + onward_share * most) AS draw
            FROM walker CROSS JOIN setting
            WHERE position < steps
        ),
        picked AS (
            SELECT
                *,
                least(floor((draw - back_share * back) / most)::BIGINT, onward_share - 1) AS onward,
                CASE
                    WHEN draw < back_share * back THEN place.back_start + least(floor(draw / back)::BIGINT, back_share - 1)
                    WHEN onward >= place.back_start THEN onward + back_share
                    ELSE onward
                END AS pick
            FROM drawn
        ),
        judged AS (
            SELECT
                p.walk,
                p.key,
                p.attempt,
                p.position,
                p.previous,
                p.place,
                g.target,
                in_out_factor = 1
                    OR p.previous IS NULL
                    OR g.target.v = p.previous
                    OR (hash(hash(p.key, -p.attempt)) >> 11)::DOUBLE / 9007199254740992 * p.most
                        < CASE WHEN n.src IS NULL THEN p.away ELSE 1 END AS accepted
            FROM picked AS p
            JOIN guide AS g
                ON g.src = p.place.v AND g.bucket = p.pick // p.place.width AND p.pick >= g.start AND p.pick < g.stop
            LEFT JOIN neighbor AS n ON in_out_factor <> 1 AND n.src = p.previous AND n.dst = g.target.v
        )
        SELECT
            walk,
            key,
            attempt,
            position + accepted::BIGINT,
            CASE WHEN accepted THEN place.v ELSE previous END,
            CASE WHEN accepted THEN target ELSE place END,
            accepted
        FROM judged
    )
)
SELECT walk, position, place.v AS v FROM walker WHERE arrived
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
  {.name = "traveling_salesman",
   .kind = GraphFunctionKind::PATH,
   .inputs = {{.name = "source", .kind = GraphInputKind::CONDITION}},
   .results = {{.name = "position", .type = "bigint"},
               {.name = "vertex", .type = "vertex", .column = "v"},
               {.name = "distance", .type = "double"}},
   .weighted = true,
   .description = "A short round trip through all vertices, one row per vertex",
   .query = R"(
WITH RECURSIVE
start AS (
    SELECT CASE
        WHEN count(source) > 0 AND count(*) FILTER (WHERE source) <> 1 THEN error('source must hold for exactly one vertex')
        ELSE coalesce(min(v) FILTER (WHERE source), min(v))
    END AS v
    FROM vertex
),
ranked AS MATERIALIZED (
    SELECT src, dst, weight, row_number() OVER (ORDER BY weight, e) AS rank
    FROM (
        SELECT e, src, dst, CASE WHEN weight >= 0 THEN weight ELSE error('edge weights must not be negative') END AS weight
        FROM edge
        WHERE src <> dst
    )
),
contracted(rank, v, other, chosen) USING KEY (rank) AS (
    SELECT min(rank), least(src, dst) AS a, greatest(src, dst) AS b, false FROM ranked GROUP BY a, b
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
),
tree AS MATERIALIZED (
    SELECT r.rank, r.src, r.dst, r.weight FROM ranked AS r JOIN contracted AS c USING (rank) WHERE c.chosen
),
arc AS (
    SELECT 2 * rank AS arc, src, dst, weight FROM tree
    UNION ALL
    SELECT 2 * rank + 1, dst, src, weight FROM tree
),
turn AS (
    SELECT
        arc,
        coalesce(
            lead(arc) OVER (PARTITION BY src ORDER BY arc),
            CASE WHEN src <> (SELECT v FROM start) THEN min(arc) OVER (PARTITION BY src) END
        ) AS following
    FROM arc
),
whole AS (
    SELECT CASE
        WHEN 2 * (SELECT count(*) FROM tree) <> 2 * (SELECT count(*) FROM vertex) - 2 THEN error('the graph is not connected')
        ELSE 2 * (SELECT count(*) FROM tree)
    END AS steps
    FROM start
    WHERE v IS NOT NULL
),
ranking(arc, following, steps) USING KEY (arc) AS (
    SELECT a.arc, t.following, 1::BIGINT
    FROM arc AS a JOIN turn AS t ON t.arc = xor(a.arc, 1) CROSS JOIN whole
    WHERE whole.steps > 0
    UNION
    SELECT r.arc, p.following, r.steps + p.steps
    FROM ranking AS r JOIN recurring.ranking AS p ON p.arc = r.following
),
visit AS (
    SELECT 0 AS place, v, 0::DOUBLE AS weight, true AS stop FROM start CROSS JOIN whole WHERE steps >= 0
    UNION ALL
    SELECT w.steps - r.steps + 1, a.dst, a.weight, r.steps > b.steps OR r.steps = 1
    FROM ranking AS r
    JOIN ranking AS b ON b.arc = xor(r.arc, 1)
    JOIN arc AS a ON a.arc = r.arc
    CROSS JOIN whole AS w
),
placed AS (
    SELECT *, count(*) FILTER (WHERE stop) OVER (ORDER BY place ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS leg
    FROM visit
),
direct AS (
    SELECT l.leg, r.weight
    FROM (
        SELECT leg, max(v) FILTER (WHERE stop) AS v, lag(max(v) FILTER (WHERE stop)) OVER (ORDER BY leg) AS before, sum(weight) AS detour
        FROM placed
        GROUP BY leg
    ) AS l
    JOIN (
        SELECT least(src, dst) AS a, greatest(src, dst) AS b, min(weight) AS weight FROM ranked GROUP BY a, b
    ) AS r ON r.a = least(l.v, l.before) AND r.b = greatest(l.v, l.before) AND r.weight <= l.detour * (1 + 1e-12)
)
SELECT
    row_number() OVER (ORDER BY p.place) - 1 AS position,
    p.v,
    sum(coalesce(d.weight, p.weight)) OVER (ORDER BY p.place ROWS UNBOUNDED PRECEDING) AS distance
FROM placed AS p LEFT JOIN direct AS d USING (leg)
WHERE p.stop OR d.leg IS NULL
)"},
};

}  // namespace

void RegisterGraphPaths(BuiltinFunctions& builtins) {
  for (const auto& function : kGraphPaths) {
    builtins.AddGraphFunction(function);
  }
}

}  // namespace duckdb
