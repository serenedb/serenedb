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

constexpr GraphFunction kCommunities[] = {
  {.name = "conductance",
   .kind = GraphFunctionKind::VERTEX,
   .inputs = {{.name = "community", .kind = GraphInputKind::PROPERTY}},
   .results = {{.name = "conductance", .type = "double"}},
   .weighted = true,
   .description = "How strongly the community of the vertex is tied to the "
                  "rest of the graph",
   .query = R"(
WITH
member AS (
    SELECT v, dense_rank() OVER (ORDER BY community, CASE WHEN community IS NULL THEN v END) AS community FROM vertex
),
finish AS (
    SELECT src AS a, dst AS b, CASE WHEN weight < 0 THEN error('edge weights must not be negative') ELSE weight END AS weight
    FROM edge
    WHERE weight <> 0
    UNION ALL
    SELECT dst, src, weight FROM edge WHERE weight <> 0
),
volume AS (
    SELECT a.community, count(*) AS ends, sum(f.weight) AS weight,
        sum(CASE WHEN a.community = b.community THEN 0 ELSE f.weight END) AS leaving
    FROM finish AS f JOIN member AS a ON a.v = f.a JOIN member AS b ON b.v = f.b
    GROUP BY a.community
),
total AS (SELECT sum(ends) AS ends, sum(weight) AS weight FROM volume)
SELECT m.v,
    CASE WHEN c.ends < total.ends THEN c.leaving / nullif(least(c.weight, total.weight - c.weight), 0) END AS conductance
FROM member AS m
LEFT JOIN volume AS c ON c.community = m.community
CROSS JOIN total
)"},
  {.name = "connected_components",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "component", .type = "bigint"}},
   .description = "The component of the vertex: vertices that some path "
                  "connects, whatever the direction of its edges",
   .query = R"(
WITH RECURSIVE
contracted(v, other, joined) AS (
    SELECT least(src, dst) AS a, greatest(src, dst) AS b, false FROM edge WHERE src <> dst GROUP BY a, b
    UNION ALL
    (
        WITH RECURSIVE
        neighbour AS (
            SELECT v, other FROM contracted WHERE NOT joined
            UNION ALL
            SELECT other, v FROM contracted WHERE NOT joined
        ),
        root(v, parent) USING KEY (v) AS (
            SELECT v, least(v, min(other)) FROM neighbour GROUP BY v
            UNION
            SELECT r.v, p.parent FROM root AS r JOIN recurring.root AS p ON p.v = r.parent
        )
        SELECT v, parent, true FROM root WHERE parent <> v
        UNION ALL
        SELECT least(x.parent, y.parent) AS a, greatest(x.parent, y.parent) AS b, false
        FROM contracted AS c JOIN root AS x ON x.v = c.v JOIN root AS y ON y.v = c.other
        WHERE NOT c.joined
        GROUP BY a, b
        HAVING a < b
    )
),
found(v, component) USING KEY (v) AS (
    SELECT vertex.v, coalesce(c.other, vertex.v)
    FROM vertex LEFT JOIN (SELECT v, other FROM contracted WHERE joined) AS c ON c.v = vertex.v
    UNION
    SELECT f.v, p.component FROM found AS f JOIN recurring.found AS p ON p.v = f.component
)
SELECT v, component FROM found
)"},
  {.name = "core_number",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "core", .type = "bigint"}},
   .description = "The largest k for which the vertex belongs to a k-core",
   .query = R"(
WITH RECURSIVE
pair AS (SELECT least(src, dst) AS a, greatest(src, dst) AS b FROM edge WHERE src <> dst GROUP BY a, b),
neighbour AS MATERIALIZED (SELECT a, b FROM pair UNION ALL SELECT b, a FROM pair),
peeled(v, degree, core) USING KEY (v) AS (
    SELECT vertex.v, count(n.b), NULL::BIGINT
    FROM vertex LEFT JOIN neighbour AS n ON n.a = vertex.v
    GROUP BY vertex.v
    UNION
    (
        WITH
        touched AS MATERIALIZED (
            SELECT r.v, r.degree, r.core, c.removed, c.level
            FROM (
                SELECT n.b AS v, count(*) AS removed, max(p.core) AS level
                FROM peeled AS p JOIN neighbour AS n ON n.a = p.v
                WHERE p.core IS NOT NULL
                GROUP BY n.b
            ) AS c
            JOIN recurring.peeled AS r ON r.v = c.v
        )
        SELECT
            v,
            CASE WHEN core IS NULL THEN degree - removed ELSE degree END,
            CASE WHEN core IS NULL AND degree - removed <= level THEN level ELSE core END
        FROM touched
        UNION ALL
        SELECT r.v, r.degree, r.degree
        FROM recurring.peeled AS r
        JOIN (SELECT true AS ended WHERE NOT EXISTS (SELECT 1 FROM touched WHERE core IS NULL)) AS level ON level.ended = (r.core IS NULL)
        QUALIFY r.degree = min(r.degree) OVER ()
    )
)
SELECT v, core FROM peeled
)"},
  {.name = "label_propagation",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "iterations",
                   .type = "bigint",
                   .default_value = "10"}},
   .results = {{.name = "community", .type = "bigint"}},
   .description = "The community of the vertex by label propagation (CDLP)",
   .query = R"(
WITH RECURSIVE
neighbour AS MATERIALIZED (
    SELECT a, b, count(*) AS edges
    FROM (SELECT src AS a, dst AS b FROM edge UNION ALL SELECT dst, src FROM edge) AS link
    GROUP BY a, b
),
step(v, community, iteration) USING KEY (v) AS (
    SELECT v, v, 0 FROM vertex
    UNION
    (
        WITH
        awake AS (SELECT DISTINCT n.a AS v FROM step AS s JOIN neighbour AS n ON n.b = s.v),
        vote AS (
            SELECT n.a AS v, r.community, sum(n.edges) AS votes
            FROM awake AS w JOIN neighbour AS n ON n.a = w.v JOIN recurring.step AS r ON r.v = n.b
            GROUP BY n.a, r.community
        ),
        winner AS (SELECT v, min({rank: -votes, community: community}) AS best FROM vote GROUP BY v)
        SELECT r.v, w.best.community, (SELECT max(iteration) + 1 FROM step)
        FROM winner AS w JOIN recurring.step AS r ON r.v = w.v
        WHERE w.best.community <> r.community
            AND (SELECT max(iteration) FROM step) < CASE WHEN iterations >= 0 THEN iterations ELSE error('iterations must not be negative') END
    )
)
SELECT v, community FROM step
)"},
  {.name = "local_clustering_coefficient",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "coefficient", .type = "double"}},
   .description = "How close the neighbors of the vertex are to being all "
                  "connected to each other",
   .query = R"(
WITH
pair AS (
    SELECT least(src, dst) AS a, greatest(src, dst) AS b,
        CASE WHEN directed AND min(src) = max(src) THEN 1 ELSE 2 END AS directions
    FROM edge
    WHERE src <> dst
    GROUP BY a, b
),
ranked AS MATERIALIZED (
    SELECT v, row_number() OVER (ORDER BY count(*), v) AS rank,
        sum(directions) * (sum(directions) - 1) - 2 * count(*) FILTER (WHERE directions = 2) AS possible
    FROM (SELECT a AS v, directions FROM pair UNION ALL SELECT b, directions FROM pair) AS link
    GROUP BY v
),
arc AS MATERIALIZED (
    SELECT least(x.rank, y.rank) AS a, greatest(x.rank, y.rank) AS b, p.directions
    FROM pair AS p JOIN ranked AS x ON x.v = p.a JOIN ranked AS y ON y.v = p.b
),
triangle AS (
    SELECT x.a, x.b, y.b AS c, x.directions * y.directions * z.directions AS ways
    FROM arc AS x JOIN arc AS y ON y.a = x.a AND y.b > x.b JOIN arc AS z ON z.a = x.b AND z.b = y.b
),
counted AS (
    SELECT rank, sum(ways) AS triangles
    FROM (SELECT unnest([a, b, c]) AS rank, ways FROM triangle) AS corner
    GROUP BY rank
)
SELECT vertex.v, coalesce(c.triangles::DOUBLE / r.possible, 0) AS coefficient
FROM vertex LEFT JOIN ranked AS r ON r.v = vertex.v LEFT JOIN counted AS c ON c.rank = r.rank
)"},
  {.name = "louvain",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "resolution", .type = "double", .default_value = "1.0"},
      {.name = "tolerance", .type = "double", .default_value = "1e-4"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "community", .type = "bigint"},
               {.name = "levels", .type = "bigint[]"}},
   .weighted = true,
   .description = "The community of the vertex by the Louvain method",
   .query = R"(
WITH RECURSIVE
scale AS (
    SELECT 2.0 ** (50 - ceil(log2(count(*) * max(CASE WHEN weight < 0 THEN error('edge weights must not be negative') ELSE weight END)))) AS factor
    FROM edge
    WHERE weight <> 0
),
link AS (
    SELECT src, dst, round(weight * factor) AS weight FROM edge CROSS JOIN scale
    UNION ALL
    SELECT dst, src, round(weight * factor) FROM edge CROSS JOIN scale WHERE NOT directed
),
total AS (
    SELECT sum(weight) AS weight,
        CASE WHEN resolution >= 0 THEN resolution ELSE error('resolution must not be negative') END / sum(weight) AS price,
        CASE WHEN tolerance >= 0 THEN tolerance ELSE error('tolerance must not be negative') END * sum(weight) AS enough
    FROM link
),
finish AS (
    SELECT src AS a, dst AS b, weight, weight AS outgoing, 0::DOUBLE AS incoming FROM link WHERE weight > 0
    UNION ALL
    SELECT dst, src, weight, 0, weight FROM link WHERE weight > 0
),
degree AS (SELECT a AS v, sum(outgoing) AS outgoing, sum(incoming) AS incoming FROM finish GROUP BY a),
neighbour AS MATERIALIZED (
    SELECT a, b, sum(weight) AS weight FROM finish WHERE a <> b GROUP BY a, b
    UNION ALL
    SELECT v, v, 0 FROM degree
),
step(v, community, level) AS (
    SELECT v, v, 0 FROM vertex
    UNION ALL
    (
        WITH RECURSIVE
        tie AS MATERIALIZED (
            SELECT a.community AS a, b.community AS b, CASE WHEN a.community = b.community THEN 0 ELSE sum(n.weight) END AS weight
            FROM neighbour AS n JOIN step AS a ON a.v = n.a JOIN step AS b ON b.v = n.b
            GROUP BY a.community, b.community
        ),
        place(node, community, outgoing, incoming, gain) USING KEY (node) AS (
            SELECT s.community, s.community, sum(d.outgoing), sum(d.incoming), max(total.weight)::DECIMAL(38, 6)
            FROM step AS s JOIN degree AS d ON d.v = s.v CROSS JOIN total
            GROUP BY s.community
            UNION ALL
            (
                WITH
                community AS (
                    SELECT community, sum(outgoing) AS outgoing, sum(incoming) AS incoming
                    FROM recurring.place
                    GROUP BY community
                ),
                active AS (
                    SELECT node, gain FROM place CROSS JOIN total WHERE (SELECT sum(gain) FROM place) > total.enough
                ),
                awake AS (
                    SELECT node FROM active
                    UNION
                    SELECT t.a FROM active AS m JOIN tie AS t ON t.b = m.node WHERE m.gain IS NOT NULL
                ),
                near AS MATERIALIZED (SELECT t.a, t.b, t.weight FROM awake AS w JOIN tie AS t ON t.a = w.node),
                pull AS (
                    SELECT n.a AS node, p.community, sum(n.weight) AS weight
                    FROM near AS n JOIN recurring.place AS p ON p.node = n.b
                    GROUP BY n.a, p.community
                ),
                offer AS (
                    SELECT p.node, p.community AS source, c.community AS target, p.outgoing, p.incoming,
                        l.weight - total.price * (p.outgoing * c.incoming + p.incoming * c.outgoing
                            - CASE WHEN c.community = p.community THEN 2 * p.outgoing * p.incoming ELSE 0 END) AS score
                    FROM pull AS l
                    JOIN recurring.place AS p ON p.node = l.node
                    JOIN community AS c ON c.community = l.community
                    CROSS JOIN total
                ),
                best AS (
                    SELECT o.node, o.source, o.outgoing, o.incoming,
                        min({loss: s.score - o.score, mix: hash(xor(o.node, o.target)), target: o.target}) AS best
                    FROM offer AS o JOIN offer AS s ON s.node = o.node AND s.target = s.source
                    WHERE o.score - s.score > 1e-12 * (o.outgoing + o.incoming)
                    GROUP BY o.node, o.source, o.outgoing, o.incoming
                ),
                wish AS (
                    SELECT node, source, best.target AS target, outgoing, incoming, -best.loss AS gain,
                        row_number() OVER (ORDER BY best.loss / (outgoing + incoming), hash(node), node) AS turn
                    FROM best
                ),
                role AS (
                    SELECT community, arg_min(takes, turn) AS takes
                    FROM (SELECT source AS community, turn, false AS takes FROM wish UNION ALL SELECT target, turn, true FROM wish) AS both_ends
                    GROUP BY community
                ),
                mover AS (
                    SELECT w.*
                    FROM wish AS w
                    JOIN role AS s ON s.community = w.source AND NOT s.takes
                    JOIN role AS t ON t.community = w.target AND t.takes
                ),
                together AS (
                    SELECT m.node, sum(n.weight) FILTER (WHERE earlier.target = m.target AND earlier.turn < m.turn) AS weight
                    FROM near AS n JOIN mover AS m ON m.node = n.a JOIN mover AS earlier ON earlier.node = n.b
                    GROUP BY m.node
                ),
                queue AS (
                    SELECT m.node, m.target, m.turn,
                        (m.gain + coalesce(t.weight, 0) - total.price * (
                            m.outgoing * (sum(m.incoming) OVER leaving + sum(m.incoming) OVER joining)
                            + m.incoming * (sum(m.outgoing) OVER leaving + sum(m.outgoing) OVER joining)
                            - 4 * m.outgoing * m.incoming))::DECIMAL(38, 6) AS gain
                    FROM mover AS m LEFT JOIN together AS t ON t.node = m.node CROSS JOIN total
                    WINDOW leaving AS (PARTITION BY m.source ORDER BY m.turn), joining AS (PARTITION BY m.target ORDER BY m.turn)
                ),
                accepted AS (
                    SELECT target, min({loss: -progress, turn: turn}) AS last
                    FROM (SELECT target, turn, sum(gain) OVER (PARTITION BY target ORDER BY turn) AS progress FROM queue) AS running
                    GROUP BY target
                ),
                move AS (
                    SELECT q.node, q.target, q.gain
                    FROM queue AS q JOIN accepted AS a ON a.target = q.target AND q.turn <= a.last.turn AND a.last.loss < 0
                )
                SELECT w.node, coalesce(m.target, w.source), w.outgoing, w.incoming, m.gain
                FROM wish AS w LEFT JOIN move AS m ON m.node = w.node
            )
        )
        SELECT s.v, min(s.v) OVER (PARTITION BY coalesce(p.community, s.community)), s.level + 1
        FROM step AS s LEFT JOIN place AS p ON p.node = s.community
        WHERE EXISTS (SELECT 1 FROM place WHERE community <> node)
    )
)
SELECT v, arg_max(community, level) AS community, coalesce(list(community ORDER BY level) FILTER (WHERE level > 0), []) AS levels
FROM step
GROUP BY v
)"},
  {.name = "modularity",
   .kind = GraphFunctionKind::GRAPH,
   .inputs = {{.name = "community", .kind = GraphInputKind::PROPERTY}},
   .parameters =
     {{.name = "resolution", .type = "double", .default_value = "1.0"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "modularity", .type = "double"}},
   .weighted = true,
   .description = "How much more weight lies inside the communities than "
                  "chance would put there",
   .query = R"(
WITH
member AS (
    SELECT v, dense_rank() OVER (ORDER BY community, CASE WHEN community IS NULL THEN v END) AS community FROM vertex
),
link AS (
    SELECT src, dst, weight FROM edge
    UNION ALL
    SELECT dst, src, weight FROM edge WHERE NOT directed
),
total AS (SELECT sum(weight) AS weight FROM link),
inside AS (
    SELECT sum(l.weight) AS weight
    FROM link AS l
    JOIN member AS a ON a.v = l.src
    JOIN member AS b ON b.v = l.dst AND b.community = a.community
),
outgoing AS (
    SELECT m.community, sum(l.weight) AS weight
    FROM link AS l JOIN member AS m ON m.v = l.src GROUP BY ALL
),
incoming AS (
    SELECT m.community, sum(l.weight) AS weight
    FROM link AS l JOIN member AS m ON m.v = l.dst GROUP BY ALL
),
expected AS (
    SELECT sum(o.weight * i.weight) AS weight
    FROM outgoing AS o JOIN incoming AS i ON i.community = o.community
)
SELECT
    CASE WHEN total.weight > 0
         THEN coalesce(inside.weight, 0) / total.weight
              - resolution * coalesce(expected.weight, 0) / (total.weight * total.weight) END AS modularity
FROM total CROSS JOIN inside CROSS JOIN expected
)"},
  {.name = "triangle_count",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "triangles", .type = "bigint"}},
   .description = "The number of triangles the vertex belongs to",
   .query = R"(
WITH
pair AS (SELECT least(src, dst) AS a, greatest(src, dst) AS b FROM edge WHERE src <> dst GROUP BY a, b),
ranked AS MATERIALIZED (
    SELECT v, row_number() OVER (ORDER BY count(*), v) AS rank
    FROM (SELECT a AS v FROM pair UNION ALL SELECT b FROM pair) AS link
    GROUP BY v
),
arc AS MATERIALIZED (
    SELECT least(x.rank, y.rank) AS a, greatest(x.rank, y.rank) AS b
    FROM pair AS p JOIN ranked AS x ON x.v = p.a JOIN ranked AS y ON y.v = p.b
),
triangle AS (
    SELECT x.a, x.b, y.b AS c
    FROM arc AS x JOIN arc AS y ON y.a = x.a AND y.b > x.b JOIN arc AS z ON z.a = x.b AND z.b = y.b
),
counted AS (
    SELECT rank, count(*) AS triangles
    FROM (SELECT unnest([a, b, c]) AS rank FROM triangle) AS corner
    GROUP BY rank
)
SELECT vertex.v, coalesce(c.triangles, 0) AS triangles
FROM vertex LEFT JOIN ranked AS r ON r.v = vertex.v LEFT JOIN counted AS c ON c.rank = r.rank
)"},
};

}  // namespace

void RegisterCommunities(BuiltinFunctions& builtins) {
  for (const auto& function : kCommunities) {
    builtins.AddGraphFunction(function);
  }
}

}  // namespace duckdb
