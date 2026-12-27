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
  {.name = "average_clustering",
   .kind = GraphFunctionKind::GRAPH,
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "average_clustering", .type = "double"}},
   .description =
     "The mean of the local clustering coefficient over all vertices",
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
SELECT
    CASE WHEN count(vertex.v) > 0 THEN coalesce(sum(c.triangles::DOUBLE / r.possible), 0) / count(vertex.v) END AS average_clustering
FROM vertex LEFT JOIN ranked AS r ON r.v = vertex.v LEFT JOIN counted AS c ON c.rank = r.rank
)"},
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
  {.name = "girvan_newman",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "communities",
                   .type = "bigint",
                   .default_value = "NULL"}},
   .results = {{.name = "community", .type = "bigint"}},
   .description =
     "The community of the vertex by the method of Girvan and Newman",
   .query = R"(
WITH RECURSIVE
link AS MATERIALIZED (SELECT DISTINCT least(src, dst) AS a, greatest(src, dst) AS b FROM edge WHERE src <> dst),
degree AS (SELECT v, count(*) AS links FROM (SELECT a AS v FROM link UNION ALL SELECT b FROM link) AS finish GROUP BY v),
split(a, b, step, community, quality) USING KEY (a, b) AS (
    SELECT a, b, 0::BIGINT, NULL::BIGINT, NULL::BIGINT FROM link
    UNION ALL
    SELECT v, v, 0::BIGINT, v, NULL::BIGINT FROM vertex
    UNION ALL
    (
        WITH RECURSIVE
        known AS MATERIALIZED (SELECT * FROM recurring.split),
        hop AS MATERIALIZED (
            SELECT a AS src, b AS dst FROM known WHERE a < b AND step = 0
            UNION ALL
            SELECT b, a FROM known WHERE a < b AND step = 0
        ),
        reached(source, v, distance, paths) USING KEY (source, v, min(distance), arg_min(paths, distance)) AS (
            SELECT v, v, 0, 1::DOUBLE FROM vertex
            UNION
            SELECT r.source, h.dst, r.distance + 1, sum(r.paths)
            FROM reached AS r JOIN hop AS h ON h.src = r.v
            GROUP BY r.source, h.dst, r.distance
        ),
        dependent(source, v, distance, paths, dependency) AS (
            SELECT source, v, distance, paths, 0::DOUBLE FROM reached WHERE distance = (SELECT max(distance) FROM reached)
            UNION ALL
            SELECT r.source, r.v, r.distance, r.paths, coalesce(r.paths * n.share, 0)
            FROM reached AS r
            LEFT JOIN (
                SELECT d.source, h.src AS v, sum((1 + d.dependency) / d.paths) AS share
                FROM dependent AS d JOIN hop AS h ON h.dst = d.v
                GROUP BY d.source, h.src
            ) AS n ON n.source = r.source AND n.v = r.v
            WHERE r.distance = (SELECT max(distance) FROM dependent) - 1
        ),
        traffic AS (
            SELECT least(h.src, h.dst) AS a, greatest(h.src, h.dst) AS b, sum(r.paths * (1 + d.dependency) / d.paths) AS paths
            FROM dependent AS d
            JOIN hop AS h ON h.dst = d.v
            JOIN reached AS r ON r.source = d.source AND r.v = h.src AND r.distance = d.distance - 1
            GROUP BY least(h.src, h.dst), greatest(h.src, h.dst)
        ),
        busiest AS (
            SELECT a, b FROM traffic WHERE paths > 0.999999999 * (SELECT max(paths) FROM traffic) ORDER BY a, b LIMIT 1
        ),
        member AS (SELECT v, min(source) AS community FROM reached GROUP BY v),
        inside AS (
            SELECT count(*) AS links
            FROM link AS l JOIN member AS a ON a.v = l.a JOIN member AS b ON b.v = l.b AND b.community = a.community
        ),
        part AS (
            SELECT m.community, coalesce(sum(d.links), 0) AS ends
            FROM member AS m LEFT JOIN degree AS d ON d.v = m.v
            GROUP BY m.community
        ),
        division AS (
            SELECT count(*) AS parts,
                CASE
                    WHEN communities IS NULL THEN 4 * (SELECT count(*) FROM link) * (SELECT links FROM inside) - sum(ends * ends)
                    WHEN communities < 1 THEN error('communities must be at least 1')
                    ELSE least(count(*), communities)
                END AS quality
            FROM part
        )
        SELECT b.a, b.b, (SELECT max(step) + 1 FROM known), NULL, NULL
        FROM busiest AS b CROSS JOIN division AS d
        WHERE communities IS NULL OR d.parts < communities
        UNION ALL
        SELECT m.v, m.v, 0, m.community, d.quality
        FROM member AS m CROSS JOIN division AS d
        WHERE NOT EXISTS (SELECT 1 FROM known AS k WHERE k.quality >= d.quality)
    )
)
SELECT a AS v, community FROM split WHERE a = b
)"},
  {.name = "infomap",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "tolerance",
                   .type = "double",
                   .default_value = "1e-4"}},
   .results = {{.name = "community", .type = "bigint"}},
   .weighted = true,
   .description = "The community of the vertex by the Infomap method",
   .query = R"(
WITH RECURSIVE
scale AS (
    SELECT 2.0 ** (40 - ceil(log2(count(*) * max(CASE WHEN weight < 0 THEN error('edge weights must not be negative') ELSE weight END)))) AS factor
    FROM edge
    WHERE weight <> 0
),
link AS (
    SELECT src, dst, round(weight * factor) AS weight FROM edge CROSS JOIN scale
    UNION ALL
    SELECT dst, src, round(weight * factor) FROM edge CROSS JOIN scale WHERE src <> dst
),
enough AS (
    SELECT CASE WHEN tolerance >= 0 THEN tolerance ELSE error('tolerance must not be negative') END * sum(weight) AS gain FROM link
),
strength AS (SELECT src AS v, sum(weight) AS weight FROM link WHERE weight > 0 GROUP BY src),
neighbour AS MATERIALIZED (SELECT src AS a, dst AS b, sum(weight) AS weight FROM link WHERE weight > 0 AND src <> dst GROUP BY src, dst),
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
        node AS MATERIALIZED (
            SELECT s.node, s.weight, coalesce(t.weight, 0) AS leaving
            FROM (SELECT s.community AS node, sum(d.weight) AS weight FROM step AS s JOIN strength AS d ON d.v = s.v GROUP BY s.community) AS s
            LEFT JOIN (SELECT a, sum(weight) AS weight FROM tie GROUP BY a) AS t ON t.a = s.node
        ),
        place(node, community, length) USING KEY (node) AS (
            SELECT node, node, 'Infinity'::DOUBLE FROM node
            UNION ALL
            (
                WITH
                pull AS (
                    SELECT t.a AS node, p.community, sum(t.weight) AS weight
                    FROM tie AS t JOIN recurring.place AS p ON p.node = t.b
                    GROUP BY t.a, p.community
                ),
                member AS (
                    SELECT p.node, p.community, n.weight, n.leaving, coalesce(l.weight, 0) AS staying
                    FROM recurring.place AS p
                    JOIN node AS n ON n.node = p.node
                    LEFT JOIN pull AS l ON l.node = p.node AND l.community = p.community
                ),
                community AS (
                    SELECT community, weight, leaving,
                        (leaving + weight) * log2(greatest(leaving + weight, 1)) - 2 * leaving * log2(greatest(leaving, 1)) AS cost
                    FROM (SELECT community, sum(weight) AS weight, sum(leaving - staying) AS leaving FROM member GROUP BY community) AS part
                ),
                total AS (
                    SELECT sum(leaving) AS leaving, sum(leaving) * log2(greatest(sum(leaving), 1)) AS cost,
                        sum(leaving) * log2(greatest(sum(leaving), 1)) + sum(cost::DECIMAL(38, 6))::DOUBLE AS length
                    FROM community
                ),
                rest AS (
                    SELECT node, source, weight, leaving, staying, change,
                        (rest_leaving + rest_weight) * log2(greatest(rest_leaving + rest_weight, 1)) - 2 * rest_leaving * log2(greatest(rest_leaving, 1)) - cost AS cost
                    FROM (
                        SELECT m.node, m.community AS source, m.weight, m.leaving, m.staying, c.cost, 2 * m.staying - m.leaving AS change,
                            c.weight - m.weight AS rest_weight, c.leaving + 2 * m.staying - m.leaving AS rest_leaving
                        FROM member AS m JOIN community AS c ON c.community = m.community
                    ) AS without_node
                ),
                offer AS (
                    SELECT node, source, target, weight, leaving, staying, pulled,
                        cost + (new_leaving + new_weight) * log2(greatest(new_leaving + new_weight, 1)) - 2 * new_leaving * log2(greatest(new_leaving, 1))
                            + new_total * log2(greatest(new_total, 1)) AS loss
                    FROM (
                        SELECT r.node, r.source, c.community AS target, r.weight, r.leaving, r.staying, l.weight AS pulled,
                            r.cost - c.cost - total.cost AS cost,
                            c.weight + r.weight AS new_weight,
                            c.leaving + r.leaving - 2 * l.weight AS new_leaving,
                            total.leaving + r.change + r.leaving - 2 * l.weight AS new_total
                        FROM pull AS l
                        JOIN rest AS r ON r.node = l.node AND r.source <> l.community
                        JOIN community AS c ON c.community = l.community
                        CROSS JOIN total
                    ) AS with_node
                ),
                best AS (
                    SELECT node, source, weight, leaving, staying, min({loss: loss, mix: hash(xor(node, target)), target: target, pulled: pulled}) AS best
                    FROM offer
                    WHERE loss < -1 AND (SELECT length FROM total) < (SELECT any_value(length) FROM place) - (SELECT gain FROM enough)
                    GROUP BY node, source, weight, leaving, staying
                ),
                wish AS (
                    SELECT node, source, best.target AS target, weight, leaving, staying, best.pulled AS pulled,
                        row_number() OVER (ORDER BY best.loss / weight, hash(node), node) AS turn
                    FROM best
                ),
                role AS (
                    SELECT community, arg_min({takes: takes, target: target}, turn) AS first
                    FROM (
                        SELECT source AS community, turn, false AS takes, target FROM wish
                        UNION ALL
                        SELECT target, turn, true, target FROM wish
                    ) AS both_ends
                    GROUP BY community
                ),
                mover AS (
                    SELECT w.*
                    FROM wish AS w
                    JOIN role AS s ON s.community = w.source
                    JOIN role AS t ON t.community = w.target
                    WHERE NOT s.first.takes AND s.first.target = w.target AND t.first.takes
                ),
                together AS (
                    SELECT m.node,
                        sum(t.weight) FILTER (WHERE earlier.target = m.target AND earlier.turn < m.turn) AS joined,
                        sum(t.weight) FILTER (WHERE earlier.source = m.source AND earlier.turn < m.turn) AS gone
                    FROM tie AS t JOIN mover AS m ON m.node = t.a JOIN mover AS earlier ON earlier.node = t.b
                    GROUP BY m.node
                ),
                change AS (
                    SELECT m.node, m.source, m.target, m.turn, m.weight,
                        2 * (m.staying - coalesce(t.gone, 0)) - m.leaving AS source_change,
                        m.leaving - 2 * (m.pulled + coalesce(t.joined, 0)) AS target_change
                    FROM mover AS m LEFT JOIN together AS t ON t.node = m.node
                ),
                state AS (
                    SELECT c.*,
                        s.weight - sum(c.weight) OVER leaving AS source_weight,
                        s.leaving + sum(c.source_change) OVER leaving AS source_leaving,
                        t.weight + sum(c.weight) OVER joining AS target_weight,
                        t.leaving + sum(c.target_change) OVER joining AS target_leaving,
                        sum(c.source_change + c.target_change) OVER joining AS total_change,
                        t.cost AS target_cost
                    FROM change AS c JOIN community AS s ON s.community = c.source JOIN community AS t ON t.community = c.target
                    WINDOW leaving AS (PARTITION BY c.source ORDER BY c.turn), joining AS (PARTITION BY c.target ORDER BY c.turn)
                ),
                queue AS (
                    SELECT node, target, turn, total_change,
                        sum(((source_leaving + source_weight) * log2(greatest(source_leaving + source_weight, 1))
                            - 2 * source_leaving * log2(greatest(source_leaving, 1))
                            - (source_leaving - source_change + source_weight + weight) * log2(greatest(source_leaving - source_change + source_weight + weight, 1))
                            + 2 * (source_leaving - source_change) * log2(greatest(source_leaving - source_change, 1)))::DECIMAL(38, 6)) OVER (PARTITION BY target ORDER BY turn)
                        + ((target_leaving + target_weight) * log2(greatest(target_leaving + target_weight, 1))
                            - 2 * target_leaving * log2(greatest(target_leaving, 1)) - target_cost)::DECIMAL(38, 6) AS cost
                    FROM state
                ),
                accepted AS (
                    SELECT q.target, min({
                        loss: q.cost + (total.leaving + q.total_change) * log2(greatest(total.leaving + q.total_change, 1)) - total.cost,
                        turn: q.turn
                    }) AS last
                    FROM queue AS q CROSS JOIN total
                    GROUP BY q.target
                )
                SELECT q.node, q.target, total.length
                FROM queue AS q JOIN accepted AS a ON a.target = q.target AND q.turn <= a.last.turn AND a.last.loss < -1
                CROSS JOIN total
            )
        )
        SELECT s.v, min(s.v) OVER (PARTITION BY coalesce(p.community, s.community)), s.level + 1
        FROM step AS s LEFT JOIN place AS p ON p.node = s.community
        WHERE EXISTS (SELECT 1 FROM place WHERE community <> node)
    )
)
SELECT v, arg_max(community, level) AS community FROM step GROUP BY v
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
  {.name = "leiden",
   .kind = GraphFunctionKind::VERTEX,
   .parameters =
     {{.name = "resolution", .type = "double", .default_value = "1.0"},
      {.name = "iterations", .type = "bigint", .default_value = "2"},
      {.name = "tolerance", .type = "double", .default_value = "1e-4"},
      {.name = "directed", .type = "boolean", .default_value = "true"}},
   .results = {{.name = "community", .type = "bigint"}},
   .weighted = true,
   .description = "The community of the vertex by the Leiden method",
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
step(v, node, community, refines, iteration) USING KEY (v) AS (
    SELECT v, v, v, false, 0 FROM vertex
    UNION ALL
    (
        WITH RECURSIVE
        member AS MATERIALIZED (
            SELECT *, CASE WHEN refines THEN node ELSE community END AS start FROM step
            WHERE iteration < CASE WHEN iterations >= 0 THEN iterations ELSE error('iterations must not be negative') END
        ),
        phase AS MATERIALIZED (SELECT bool_or(refines) AS refines FROM member),
        tie AS MATERIALIZED (
            SELECT a.node AS a, b.node AS b, CASE WHEN a.node = b.node THEN 0 ELSE sum(n.weight) END AS weight
            FROM neighbour AS n JOIN member AS a ON a.v = n.a JOIN member AS b ON b.v = n.b
            WHERE NOT a.refines OR a.community = b.community
            GROUP BY a.node, b.node
        ),
        place(node, community, outgoing, incoming, gain) USING KEY (node) AS (
            SELECT m.node, m.start, sum(d.outgoing), sum(d.incoming), max(total.weight)::DECIMAL(38, 6)
            FROM member AS m JOIN degree AS d ON d.v = m.v CROSS JOIN total
            GROUP BY m.node, m.start
            UNION ALL
            (
                WITH
                community AS (
                    SELECT community, sum(outgoing) AS outgoing, sum(incoming) AS incoming, count(*) AS nodes
                    FROM recurring.place
                    GROUP BY community
                ),
                active AS (
                    SELECT node, gain
                    FROM place CROSS JOIN total CROSS JOIN phase
                    WHERE (SELECT sum(gain) FROM place) > CASE WHEN phase.refines THEN 0 ELSE total.enough END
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
                    SELECT p.node, p.community AS source, c.community AS target, p.outgoing, p.incoming, c.nodes,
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
                    FROM offer AS o JOIN offer AS s ON s.node = o.node AND s.target = s.source CROSS JOIN phase
                    WHERE o.score - s.score > 1e-12 * (o.outgoing + o.incoming) AND (s.nodes = 1 OR NOT phase.refines)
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
        ),
        found AS (
            SELECT m.*, min(m.v) OVER (PARTITION BY coalesce(p.community, m.start)) AS part,
                bool_or(p.community <> m.start) OVER () AS changed, bool_and(m.node = m.v) OVER () AS fresh
            FROM member AS m LEFT JOIN place AS p ON p.node = m.node
        )
        SELECT v,
            CASE WHEN NOT refines THEN node WHEN changed THEN part ELSE v END,
            CASE WHEN NOT refines THEN part WHEN changed THEN community ELSE node END,
            NOT refines,
            CASE WHEN refines AND NOT changed THEN iteration + 1 ELSE iteration END
        FROM found
        WHERE refines OR changed OR NOT fresh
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
  {.name = "strongly_connected_components",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "component", .type = "bigint"}},
   .description = "The component of the vertex: vertices that reach each other "
                  "along the edges",
   .query = R"(
WITH RECURSIVE
ranked AS MATERIALIZED (SELECT v, row_number() OVER (ORDER BY hash(v), v) AS rank FROM vertex),
arc AS MATERIALIZED (
    SELECT DISTINCT s.rank AS src, d.rank AS dst
    FROM edge AS e JOIN ranked AS s ON s.v = e.src JOIN ranked AS d ON d.v = e.dst
    WHERE e.src <> e.dst
),
link AS (SELECT 0 AS side, src, dst FROM arc UNION ALL SELECT 1, dst, src FROM arc),
peeled(side, v, remaining) USING KEY (side, v, sum(remaining)) AS (
    SELECT s.side, r.rank, count(l.dst)
    FROM ranked AS r
    CROSS JOIN (VALUES (0), (1)) AS s(side)
    LEFT JOIN link AS l ON l.side = s.side AND l.dst = r.rank
    GROUP BY s.side, r.rank
    UNION
    SELECT l.side, l.dst, -1
    FROM peeled AS p JOIN link AS l ON l.side = p.side AND l.src = p.v
    WHERE p.remaining = 0
),
split(v, first, last, component) USING KEY (v) AS (
    SELECT v, 0::BIGINT, 0::BIGINT, CASE WHEN min(remaining) = 0 THEN v END FROM peeled GROUP BY v
    UNION
    SELECT
        v,
        min(label) FILTER (WHERE side = 0),
        min(label) FILTER (WHERE side = 1),
        CASE WHEN min(label) = max(label) THEN min(label) END
    FROM (
        WITH RECURSIVE
        inside AS MATERIALIZED (
            SELECT l.side, l.src, l.dst
            FROM link AS l JOIN split AS s ON s.v = l.src JOIN split AS d ON d.v = l.dst
            WHERE s.component IS NULL AND d.component IS NULL AND s.first = d.first AND s.last = d.last
        ),
        reach(side, v, label) USING KEY (side, v, min(label)) AS (
            SELECT s.side, p.v, p.v FROM split AS p CROSS JOIN (VALUES (0), (1)) AS s(side) WHERE p.component IS NULL
            UNION
            SELECT i.side, i.dst, f.label
            FROM reach AS f JOIN inside AS i ON i.side = f.side AND i.src = f.v
        )
        SELECT side, v, label FROM reach
    ) AS labelled
    GROUP BY v
)
SELECT r.v, min(r.v) OVER (PARTITION BY s.component) AS component
FROM split AS s JOIN ranked AS r ON r.rank = s.v
)"},
  {.name = "transitivity",
   .kind = GraphFunctionKind::GRAPH,
   .results = {{.name = "transitivity", .type = "double"}},
   .description = "The share of the pairs of neighbors of a common vertex that "
                  "are neighbors of each other",
   .query = R"(
WITH
pair AS (SELECT least(src, dst) AS a, greatest(src, dst) AS b FROM edge WHERE src <> dst GROUP BY a, b),
ranked AS MATERIALIZED (
    SELECT v, row_number() OVER (ORDER BY count(*), v) AS rank, count(*) AS degree
    FROM (SELECT a AS v FROM pair UNION ALL SELECT b FROM pair) AS link
    GROUP BY v
),
arc AS MATERIALIZED (
    SELECT least(x.rank, y.rank) AS a, greatest(x.rank, y.rank) AS b
    FROM pair AS p JOIN ranked AS x ON x.v = p.a JOIN ranked AS y ON y.v = p.b
),
triangle AS (
    SELECT count(*) AS triangles
    FROM arc AS x JOIN arc AS y ON y.a = x.a AND y.b > x.b JOIN arc AS z ON z.a = x.b AND z.b = y.b
),
path AS (SELECT sum(degree * (degree - 1)) / 2 AS paths FROM ranked)
SELECT CASE WHEN p.paths > 0 THEN 3 * t.triangles::DOUBLE / p.paths ELSE 0 END AS transitivity
FROM triangle AS t CROSS JOIN path AS p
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
