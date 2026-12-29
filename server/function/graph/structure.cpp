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

constexpr GraphFunction kGraphStructure[] = {
  {.name = "articulation_points",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "is_articulation_point", .type = "boolean"}},
   .description =
     "Whether the graph falls into more components without the vertex",
   .query = R"(
WITH RECURSIVE
contracted(v, other, e, joined) AS (
    SELECT least(src, dst) AS a, greatest(src, dst) AS b, min(e), false FROM edge WHERE src <> dst GROUP BY a, b
    UNION ALL
    (
        WITH RECURSIVE
        neighbour AS (
            SELECT v, other, e FROM contracted WHERE NOT joined
            UNION ALL
            SELECT other, v, e FROM contracted WHERE NOT joined
        ),
        nearest AS MATERIALIZED (SELECT v, min(other) AS other, arg_min(e, other) AS e FROM neighbour GROUP BY v),
        root(v, parent) USING KEY (v) AS (
            SELECT v, least(v, other) FROM nearest
            UNION
            SELECT r.v, p.parent FROM root AS r JOIN recurring.root AS p ON p.v = r.parent
        )
        SELECT v, other, e, true FROM nearest WHERE other < v
        UNION ALL
        SELECT least(x.parent, y.parent) AS a, greatest(x.parent, y.parent) AS b, min(c.e), false
        FROM contracted AS c JOIN root AS x ON x.v = c.v JOIN root AS y ON y.v = c.other
        WHERE NOT c.joined
        GROUP BY a, b
        HAVING a < b
    )
),
tree AS MATERIALIZED (
    SELECT c.v AS below, e.e, e.src, e.dst, row_number() OVER (ORDER BY c.v) AS number
    FROM contracted AS c JOIN edge AS e ON e.e = c.e
    WHERE c.joined
),
arc AS (SELECT number AS arc, src, dst FROM tree UNION ALL SELECT -number, dst, src FROM tree),
tour(arc, next, distance) USING KEY (arc) AS (
    SELECT arc, next, (next <> arc)::BIGINT
    FROM (
        SELECT
            -a.arc AS arc,
            coalesce(lead(a.arc) OVER around, CASE WHEN t.below IS NULL THEN -a.arc ELSE first_value(a.arc) OVER around END) AS next
        FROM arc AS a LEFT JOIN tree AS t ON t.below = a.src
        WINDOW around AS (PARTITION BY a.src ORDER BY a.arc)
    ) AS turn
    UNION
    SELECT t.arc, n.next, t.distance + n.distance FROM tour AS t JOIN recurring.tour AS n ON n.arc = t.next
),
place AS (SELECT arc, row_number() OVER (ORDER BY next, distance DESC) AS place FROM tour),
subtree AS MATERIALIZED (
    SELECT
        CASE WHEN x.place < y.place THEN t.dst ELSE t.src END AS v,
        CASE WHEN x.place < y.place THEN t.src ELSE t.dst END AS parent,
        least(x.place, y.place) AS first,
        greatest(x.place, y.place) AS last
    FROM tree AS t JOIN place AS x ON x.arc = t.number JOIN place AS y ON y.arc = -t.number
),
extra AS MATERIALIZED (
    SELECT
        e.e, e.src, e.dst,
        coalesce(s.first, 0) AS src_first, coalesce(s.last, 0) AS src_last,
        coalesce(d.first, 0) AS dst_first, coalesce(d.last, 0) AS dst_last
    FROM edge AS e LEFT JOIN subtree AS s ON s.v = e.src LEFT JOIN subtree AS d ON d.v = e.dst
    WHERE e.src <> e.dst AND NOT EXISTS (SELECT 1 FROM tree AS t WHERE t.e = e.e)
),
reached AS (
    SELECT v, min(place) AS low, max(place) AS high
    FROM (SELECT src AS v, dst_first AS place FROM extra UNION ALL SELECT dst, src_first FROM extra) AS link
    GROUP BY v
),
crossed AS MATERIALIZED (
    SELECT s.v, s.parent, min(r.low) OVER inside AS low, max(r.high) OVER inside AS high
    FROM subtree AS s LEFT JOIN reached AS r ON r.v = s.v
    WINDOW inside AS (ORDER BY s.first ROWS BETWEEN CURRENT ROW AND (s.last - s.first - 1) // 2 FOLLOWING)
),
merged(v, other, joined) AS (
    SELECT least(a, b), greatest(a, b), false
    FROM (
        SELECT src AS a, dst AS b FROM extra
        WHERE src_first > 0 AND dst_first > 0 AND (src_last < dst_first OR dst_last < src_first)
        UNION
        SELECT c.v, c.parent FROM crossed AS c JOIN subtree AS p ON p.v = c.parent
        WHERE c.low < p.first OR c.high > p.last
    ) AS together
    UNION ALL
    (
        WITH RECURSIVE
        neighbour AS (
            SELECT v, other FROM merged WHERE NOT joined
            UNION ALL
            SELECT other, v FROM merged WHERE NOT joined
        ),
        root(v, parent) USING KEY (v) AS (
            SELECT v, least(v, min(other)) FROM neighbour GROUP BY v
            UNION
            SELECT r.v, p.parent FROM root AS r JOIN recurring.root AS p ON p.v = r.parent
        )
        SELECT v, parent, true FROM root WHERE parent <> v
        UNION ALL
        SELECT least(x.parent, y.parent) AS a, greatest(x.parent, y.parent) AS b, false
        FROM merged AS c JOIN root AS x ON x.v = c.v JOIN root AS y ON y.v = c.other
        WHERE NOT c.joined
        GROUP BY a, b
        HAVING a < b
    )
),
part(v, component) USING KEY (v) AS (
    SELECT s.v, coalesce(m.other, s.v)
    FROM subtree AS s LEFT JOIN (SELECT v, other FROM merged WHERE joined) AS m ON m.v = s.v
    UNION
    SELECT f.v, p.component FROM part AS f JOIN recurring.part AS p ON p.v = f.component
)
SELECT vertex.v, coalesce(m.parts > 1, false) AS is_articulation_point
FROM vertex LEFT JOIN (
    SELECT m.v, count(DISTINCT p.component) AS parts
    FROM (SELECT v, v AS below FROM subtree UNION ALL SELECT parent, v FROM subtree) AS m JOIN part AS p ON p.v = m.below
    GROUP BY m.v
) AS m ON m.v = vertex.v
)"},
  {.name = "biconnected_components",
   .kind = GraphFunctionKind::EDGE,
   .results = {{.name = "component", .type = "bigint"}},
   .description =
     "The biconnected component of the edge: edges that a cycle connects",
   .query = R"(
WITH RECURSIVE
contracted(v, other, e, joined) AS (
    SELECT least(src, dst) AS a, greatest(src, dst) AS b, min(e), false FROM edge WHERE src <> dst GROUP BY a, b
    UNION ALL
    (
        WITH RECURSIVE
        neighbour AS (
            SELECT v, other, e FROM contracted WHERE NOT joined
            UNION ALL
            SELECT other, v, e FROM contracted WHERE NOT joined
        ),
        nearest AS MATERIALIZED (SELECT v, min(other) AS other, arg_min(e, other) AS e FROM neighbour GROUP BY v),
        root(v, parent) USING KEY (v) AS (
            SELECT v, least(v, other) FROM nearest
            UNION
            SELECT r.v, p.parent FROM root AS r JOIN recurring.root AS p ON p.v = r.parent
        )
        SELECT v, other, e, true FROM nearest WHERE other < v
        UNION ALL
        SELECT least(x.parent, y.parent) AS a, greatest(x.parent, y.parent) AS b, min(c.e), false
        FROM contracted AS c JOIN root AS x ON x.v = c.v JOIN root AS y ON y.v = c.other
        WHERE NOT c.joined
        GROUP BY a, b
        HAVING a < b
    )
),
tree AS MATERIALIZED (
    SELECT c.v AS below, e.e, e.src, e.dst, row_number() OVER (ORDER BY c.v) AS number
    FROM contracted AS c JOIN edge AS e ON e.e = c.e
    WHERE c.joined
),
arc AS (SELECT number AS arc, src, dst FROM tree UNION ALL SELECT -number, dst, src FROM tree),
tour(arc, next, distance) USING KEY (arc) AS (
    SELECT arc, next, (next <> arc)::BIGINT
    FROM (
        SELECT
            -a.arc AS arc,
            coalesce(lead(a.arc) OVER around, CASE WHEN t.below IS NULL THEN -a.arc ELSE first_value(a.arc) OVER around END) AS next
        FROM arc AS a LEFT JOIN tree AS t ON t.below = a.src
        WINDOW around AS (PARTITION BY a.src ORDER BY a.arc)
    ) AS turn
    UNION
    SELECT t.arc, n.next, t.distance + n.distance FROM tour AS t JOIN recurring.tour AS n ON n.arc = t.next
),
place AS (SELECT arc, row_number() OVER (ORDER BY next, distance DESC) AS place FROM tour),
subtree AS MATERIALIZED (
    SELECT
        t.e,
        CASE WHEN x.place < y.place THEN t.dst ELSE t.src END AS v,
        CASE WHEN x.place < y.place THEN t.src ELSE t.dst END AS parent,
        least(x.place, y.place) AS first,
        greatest(x.place, y.place) AS last
    FROM tree AS t JOIN place AS x ON x.arc = t.number JOIN place AS y ON y.arc = -t.number
),
extra AS MATERIALIZED (
    SELECT
        e.e, e.src, e.dst,
        coalesce(s.first, 0) AS src_first, coalesce(s.last, 0) AS src_last,
        coalesce(d.first, 0) AS dst_first, coalesce(d.last, 0) AS dst_last
    FROM edge AS e LEFT JOIN subtree AS s ON s.v = e.src LEFT JOIN subtree AS d ON d.v = e.dst
    WHERE e.src <> e.dst AND NOT EXISTS (SELECT 1 FROM tree AS t WHERE t.e = e.e)
),
reached AS (
    SELECT v, min(place) AS low, max(place) AS high
    FROM (SELECT src AS v, dst_first AS place FROM extra UNION ALL SELECT dst, src_first FROM extra) AS link
    GROUP BY v
),
crossed AS MATERIALIZED (
    SELECT s.v, s.parent, min(r.low) OVER inside AS low, max(r.high) OVER inside AS high
    FROM subtree AS s LEFT JOIN reached AS r ON r.v = s.v
    WINDOW inside AS (ORDER BY s.first ROWS BETWEEN CURRENT ROW AND (s.last - s.first - 1) // 2 FOLLOWING)
),
merged(v, other, joined) AS (
    SELECT least(a, b), greatest(a, b), false
    FROM (
        SELECT src AS a, dst AS b FROM extra
        WHERE src_first > 0 AND dst_first > 0 AND (src_last < dst_first OR dst_last < src_first)
        UNION
        SELECT c.v, c.parent FROM crossed AS c JOIN subtree AS p ON p.v = c.parent
        WHERE c.low < p.first OR c.high > p.last
    ) AS together
    UNION ALL
    (
        WITH RECURSIVE
        neighbour AS (
            SELECT v, other FROM merged WHERE NOT joined
            UNION ALL
            SELECT other, v FROM merged WHERE NOT joined
        ),
        root(v, parent) USING KEY (v) AS (
            SELECT v, least(v, min(other)) FROM neighbour GROUP BY v
            UNION
            SELECT r.v, p.parent FROM root AS r JOIN recurring.root AS p ON p.v = r.parent
        )
        SELECT v, parent, true FROM root WHERE parent <> v
        UNION ALL
        SELECT least(x.parent, y.parent) AS a, greatest(x.parent, y.parent) AS b, false
        FROM merged AS c JOIN root AS x ON x.v = c.v JOIN root AS y ON y.v = c.other
        WHERE NOT c.joined
        GROUP BY a, b
        HAVING a < b
    )
),
part(v, component) USING KEY (v) AS (
    SELECT s.v, coalesce(m.other, s.v)
    FROM subtree AS s LEFT JOIN (SELECT v, other FROM merged WHERE joined) AS m ON m.v = s.v
    UNION
    SELECT f.v, p.component FROM part AS f JOIN recurring.part AS p ON p.v = f.component
),
owner AS (
    SELECT e, v FROM subtree
    UNION ALL
    SELECT e, CASE WHEN src_first > dst_first THEN src ELSE dst END FROM extra
)
SELECT edge.e, CASE WHEN p.component IS NULL THEN edge.e ELSE min(edge.e) OVER (PARTITION BY p.component) END AS component
FROM edge LEFT JOIN owner AS o ON o.e = edge.e LEFT JOIN part AS p ON p.v = o.v
)"},
  {.name = "bipartite_matching",
   .kind = GraphFunctionKind::EDGE,
   .results = {{.name = "in_matching", .type = "boolean"}},
   .description =
     "Whether the edge belongs to a largest matching of a bipartite graph",
   .query = R"(
WITH RECURSIVE
checked AS (
    SELECT CASE WHEN EXISTS (SELECT 1 FROM edge AS a JOIN edge AS b ON b.src = a.dst)
                THEN error('edges must go from the left side to the right side, but a vertex has both incoming and outgoing edges')
                ELSE true END AS valid
),
link AS MATERIALIZED (
    SELECT l, r, e, (dense_rank() OVER (ORDER BY l) - dense_rank() OVER (ORDER BY r) + n) % n AS turn
    FROM (SELECT src AS l, dst AS r, min(e) AS e FROM edge GROUP BY src, dst) AS k
    CROSS JOIN (SELECT count(*) AS n FROM vertex) AS size
),
matched(r, l) USING KEY (r) AS (
    SELECT DISTINCT r, NULL::BIGINT FROM link
    UNION
    SELECT * FROM (
        WITH RECURSIVE
        known AS MATERIALIZED (SELECT * FROM recurring.matched),
        tree(r, l, mate, root) USING KEY (r) AS (
            SELECT k.r, arg_min(k.l, k.turn), m.l, arg_min(k.l, k.turn)
            FROM link AS k
            JOIN known AS m ON m.r = k.r
            WHERE NOT EXISTS (SELECT 1 FROM known AS o WHERE o.l = k.l)
            GROUP BY k.r, m.l
            UNION
            SELECT k.r, arg_min(k.l, k.turn), m.l, arg_min(t.root, k.turn)
            FROM tree AS t
            JOIN link AS k ON k.l = t.mate
            JOIN known AS m ON m.r = k.r
            LEFT JOIN recurring.tree AS seen ON seen.r = k.r
            WHERE seen.r IS NULL AND NOT EXISTS (SELECT 1 FROM tree AS o WHERE o.root = t.root AND o.mate IS NULL)
            GROUP BY k.r, m.l
        ),
        path(r, l) AS (
            SELECT t.r, t.l
            FROM tree AS t
            JOIN (SELECT min(r) AS r FROM tree WHERE mate IS NULL GROUP BY root) AS last ON last.r = t.r
            UNION ALL
            SELECT t.r, t.l FROM path AS p JOIN tree AS t ON t.mate = p.l
        )
        SELECT r, l FROM path
    ) AS phase
)
SELECT edge.e, m.r IS NOT NULL AS in_matching
FROM edge
CROSS JOIN checked
LEFT JOIN link AS k ON k.e = edge.e
LEFT JOIN matched AS m ON m.r = k.r AND m.l = k.l
WHERE checked.valid
)"},
  {.name = "bridges",
   .kind = GraphFunctionKind::EDGE,
   .results = {{.name = "is_bridge", .type = "boolean"}},
   .description =
     "Whether the graph falls into more components without the edge",
   .query = R"(
WITH RECURSIVE
contracted(v, other, e, joined) AS (
    SELECT least(src, dst) AS a, greatest(src, dst) AS b, min(e), false FROM edge WHERE src <> dst GROUP BY a, b
    UNION ALL
    (
        WITH RECURSIVE
        neighbour AS (
            SELECT v, other, e FROM contracted WHERE NOT joined
            UNION ALL
            SELECT other, v, e FROM contracted WHERE NOT joined
        ),
        nearest AS MATERIALIZED (SELECT v, min(other) AS other, arg_min(e, other) AS e FROM neighbour GROUP BY v),
        root(v, parent) USING KEY (v) AS (
            SELECT v, least(v, other) FROM nearest
            UNION
            SELECT r.v, p.parent FROM root AS r JOIN recurring.root AS p ON p.v = r.parent
        )
        SELECT v, other, e, true FROM nearest WHERE other < v
        UNION ALL
        SELECT least(x.parent, y.parent) AS a, greatest(x.parent, y.parent) AS b, min(c.e), false
        FROM contracted AS c JOIN root AS x ON x.v = c.v JOIN root AS y ON y.v = c.other
        WHERE NOT c.joined
        GROUP BY a, b
        HAVING a < b
    )
),
tree AS MATERIALIZED (
    SELECT c.v AS below, e.e, e.src, e.dst, row_number() OVER (ORDER BY c.v) AS number
    FROM contracted AS c JOIN edge AS e ON e.e = c.e
    WHERE c.joined
),
arc AS (SELECT number AS arc, src, dst FROM tree UNION ALL SELECT -number, dst, src FROM tree),
tour(arc, next, distance) USING KEY (arc) AS (
    SELECT arc, next, (next <> arc)::BIGINT
    FROM (
        SELECT
            -a.arc AS arc,
            coalesce(lead(a.arc) OVER around, CASE WHEN t.below IS NULL THEN -a.arc ELSE first_value(a.arc) OVER around END) AS next
        FROM arc AS a LEFT JOIN tree AS t ON t.below = a.src
        WINDOW around AS (PARTITION BY a.src ORDER BY a.arc)
    ) AS turn
    UNION
    SELECT t.arc, n.next, t.distance + n.distance FROM tour AS t JOIN recurring.tour AS n ON n.arc = t.next
),
place AS (SELECT arc, row_number() OVER (ORDER BY next, distance DESC) AS place FROM tour),
subtree AS MATERIALIZED (
    SELECT
        t.e,
        CASE WHEN x.place < y.place THEN t.dst ELSE t.src END AS v,
        least(x.place, y.place) AS first,
        greatest(x.place, y.place) AS last
    FROM tree AS t JOIN place AS x ON x.arc = t.number JOIN place AS y ON y.arc = -t.number
),
extra AS (
    SELECT src, dst FROM edge WHERE src <> dst AND NOT EXISTS (SELECT 1 FROM tree AS t WHERE t.e = edge.e)
),
reached AS (
    SELECT l.v, min(coalesce(s.first, 0)) AS low, max(coalesce(s.first, 0)) AS high
    FROM (SELECT src AS v, dst AS other FROM extra UNION ALL SELECT dst, src FROM extra) AS l
    LEFT JOIN subtree AS s ON s.v = l.other
    GROUP BY l.v
),
crossed AS (
    SELECT s.e, s.first, s.last, min(r.low) OVER inside AS low, max(r.high) OVER inside AS high
    FROM subtree AS s LEFT JOIN reached AS r ON r.v = s.v
    WINDOW inside AS (ORDER BY s.first ROWS BETWEEN CURRENT ROW AND (s.last - s.first - 1) // 2 FOLLOWING)
)
SELECT edge.e, c.e IS NOT NULL AS is_bridge
FROM edge LEFT JOIN crossed AS c
    ON c.e = edge.e AND coalesce(c.low, c.first) >= c.first AND coalesce(c.high, c.last) <= c.last
)"},
  {.name = "cycles",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "on_cycle", .type = "boolean"}},
   .description = "Whether the vertex lies on a cycle",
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
SELECT
    r.v,
    count(*) OVER (PARTITION BY s.component) > 1 OR EXISTS (SELECT 1 FROM edge AS e WHERE e.src = r.v AND e.dst = r.v) AS on_cycle
FROM split AS s JOIN ranked AS r ON r.rank = s.v
)"},
  {.name = "degree_assortativity",
   .kind = GraphFunctionKind::GRAPH,
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "assortativity", .type = "double"}},
   .weighted = true,
   .description =
     "How similar the degrees of connected vertices are, between -1 and 1",
   .query = R"(
WITH
link AS (
    SELECT src, dst, weight FROM edge
    UNION ALL
    SELECT dst, src, weight FROM edge WHERE NOT directed AND src <> dst
),
stub AS (
    SELECT src AS v, 'out' AS side, weight FROM edge
    UNION ALL
    SELECT dst, CASE WHEN directed THEN 'in' ELSE 'out' END, weight FROM edge
),
degree AS (SELECT v, side, sum(weight) AS degree FROM stub GROUP BY v, side)
SELECT corr(a.degree, b.degree) AS assortativity
FROM link
JOIN degree AS a ON a.v = link.src AND a.side = 'out'
JOIN degree AS b ON b.v = link.dst AND b.side = CASE WHEN directed THEN 'in' ELSE 'out' END
)"},
  {.name = "density",
   .kind = GraphFunctionKind::GRAPH,
   .parameters = {{.name = "directed",
                   .type = "boolean",
                   .default_value = "true"}},
   .results = {{.name = "density", .type = "double"}},
   .description = "The share of all possible edges that the graph has",
   .query = R"(
SELECT CASE WHEN v.n > 1 THEN (CASE WHEN directed THEN 1 ELSE 2 END) * e.n / (v.n::DOUBLE * (v.n - 1)) ELSE 0 END AS density
FROM (SELECT count(*) AS n FROM vertex) AS v
CROSS JOIN (SELECT count(*) AS n FROM edge) AS e
)"},
  {.name = "has_cycle",
   .kind = GraphFunctionKind::GRAPH,
   .results = {{.name = "has_cycle", .type = "boolean"}},
   .description = "Whether the graph has a cycle",
   .query = R"(
WITH RECURSIVE
waiting(v, incoming) USING KEY (v, sum(incoming)) AS (
    SELECT vertex.v, count(e.dst)
    FROM vertex LEFT JOIN edge AS e ON e.dst = vertex.v
    GROUP BY vertex.v
    UNION
    SELECT e.dst, -1 FROM waiting AS w JOIN edge AS e ON e.src = w.v WHERE w.incoming = 0
)
SELECT EXISTS (SELECT 1 FROM waiting WHERE incoming > 0) AS has_cycle
)"},
  {.name = "large_clique",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "in_clique", .type = "boolean"}},
   .description = "Whether the vertex belongs to a large clique of the graph",
   .query = R"(
WITH RECURSIVE
link AS (
    SELECT src, dst FROM edge WHERE src <> dst
    UNION
    SELECT dst, src FROM edge WHERE src <> dst
),
ranked AS (
    SELECT src AS v, row_number() OVER (ORDER BY count(*) DESC, src) AS place FROM link GROUP BY src
),
near AS (
    SELECT a.place AS a, b.place AS b
    FROM link JOIN ranked AS a ON a.v = link.src JOIN ranked AS b ON b.v = link.dst
),
candidate(start, size, place) AS (
    SELECT a, 1, b FROM near
    UNION ALL
    SELECT c.start, c.size + 1, c.place
    FROM candidate AS c
    JOIN (SELECT start, min(place) AS place FROM candidate GROUP BY start) AS next USING (start)
    JOIN near AS n ON n.a = next.place AND n.b = c.place
),
best AS (
    SELECT start FROM candidate ORDER BY size DESC, start LIMIT 1
),
member AS (
    SELECT start AS place FROM best
    UNION ALL
    SELECT min(place) FROM candidate JOIN best USING (start) GROUP BY size
)
SELECT
    vertex.v,
    m.place IS NOT NULL OR vertex.v = (SELECT min(v) FROM vertex) AND NOT EXISTS (SELECT 1 FROM best) AS in_clique
FROM vertex LEFT JOIN ranked AS r USING (v) LEFT JOIN member AS m USING (place)
)"},
  {.name = "maximal_independent_set",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "in_set", .type = "boolean"}},
   .description = "Whether the vertex belongs to a maximal set of vertices "
                  "without edges between them",
   .query = R"(
WITH RECURSIVE
ranked AS (
    SELECT v, row_number() OVER (ORDER BY hash(hash(seed::BIGINT, v)), v) AS place FROM vertex
),
later AS (
    SELECT DISTINCT least(a.place, b.place) AS earlier, greatest(a.place, b.place) AS place
    FROM edge AS e
    JOIN ranked AS a ON a.v = e.src
    JOIN ranked AS b ON b.v = e.dst
    WHERE e.src <> e.dst
),
decided(place, waiting, in_set) USING KEY (place) AS (
    SELECT r.place, count(l.earlier), CASE WHEN count(l.earlier) = 0 THEN true END
    FROM ranked AS r LEFT JOIN later AS l ON l.place = r.place
    GROUP BY r.place
    UNION
    SELECT
        r.place,
        r.waiting - s.settled,
        CASE WHEN s.refused THEN false WHEN r.waiting = s.settled THEN true END
    FROM (
        SELECT l.place, count(*) AS settled, bool_or(d.in_set) AS refused
        FROM decided AS d JOIN later AS l ON l.earlier = d.place
        WHERE d.in_set IS NOT NULL
        GROUP BY l.place
    ) AS s
    JOIN recurring.decided AS r ON r.place = s.place
    WHERE r.in_set IS NULL
)
SELECT r.v, d.in_set FROM ranked AS r JOIN decided AS d USING (place)
)"},
  {.name = "maximal_matching",
   .kind = GraphFunctionKind::EDGE,
   .parameters = {{.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "in_matching", .type = "boolean"}},
   .description = "Whether the edge belongs to a maximal set of edges without "
                  "common vertices",
   .query = R"(
WITH RECURSIVE
step(e, a, b, place, chosen) AS (
    SELECT e, a, b, row_number() OVER (ORDER BY hash(hash(seed::BIGINT, e)), e), false
    FROM (
        SELECT least(src, dst) AS a, greatest(src, dst) AS b, min(e) AS e
        FROM edge
        WHERE src <> dst
        GROUP BY least(src, dst), greatest(src, dst)
    )
    UNION ALL
    (
        WITH matched AS (
            SELECT v, place
            FROM (
                SELECT v, min(place) AS place
                FROM (
                    SELECT a AS v, place FROM step WHERE NOT chosen
                    UNION ALL
                    SELECT b, place FROM step WHERE NOT chosen
                )
                GROUP BY v
            )
            QUALIFY count(*) OVER (PARTITION BY place) = 2
        )
        SELECT s.e, s.a, s.b, s.place, x.v IS NOT NULL
        FROM step AS s
        LEFT JOIN matched AS x ON x.v = s.a
        LEFT JOIN matched AS y ON y.v = s.b
        WHERE NOT s.chosen AND (x.place = s.place OR x.v IS NULL AND y.v IS NULL)
    )
)
SELECT edge.e, s.e IS NOT NULL AS in_matching
FROM edge LEFT JOIN (SELECT e FROM step WHERE chosen) AS s ON s.e = edge.e
)"},
  {.name = "topological_order",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "level", .type = "bigint"},
               {.name = "position", .type = "bigint"}},
   .description = "The place of the vertex in an order in which every edge "
                  "leads to a later vertex",
   .query = R"(
WITH RECURSIVE
waiting(v, incoming, level) USING KEY (v, sum(incoming), max(level)) AS (
    SELECT vertex.v, count(e.dst), 0::BIGINT
    FROM vertex LEFT JOIN edge AS e ON e.dst = vertex.v
    GROUP BY vertex.v
    UNION
    SELECT e.dst, -1, w.level + 1
    FROM waiting AS w JOIN edge AS e ON e.src = w.v
    WHERE w.incoming = 0
),
placed AS (SELECT v, CASE WHEN incoming = 0 THEN level END AS level FROM waiting)
SELECT v, level, CASE WHEN level IS NOT NULL THEN row_number() OVER (ORDER BY level, v) END AS position
FROM placed
)"},
  {.name = "vertex_coloring",
   .kind = GraphFunctionKind::VERTEX,
   .results = {{.name = "color", .type = "bigint"}},
   .description = "A color of the vertex that none of its neighbors has",
   .query = R"(
WITH RECURSIVE
pair AS (SELECT least(src, dst) AS a, greatest(src, dst) AS b FROM edge WHERE src <> dst GROUP BY a, b),
ranked AS MATERIALIZED (
    SELECT vertex.v, row_number() OVER (ORDER BY count(l.v) DESC, vertex.v) AS rank
    FROM vertex LEFT JOIN (SELECT a AS v FROM pair UNION ALL SELECT b FROM pair) AS l ON l.v = vertex.v
    GROUP BY vertex.v
),
arc AS MATERIALIZED (
    SELECT least(x.rank, y.rank) AS earlier, greatest(x.rank, y.rank) AS later
    FROM pair AS p JOIN ranked AS x ON x.v = p.a JOIN ranked AS y ON y.v = p.b
),
colored(rank, waiting, color) USING KEY (rank, sum(waiting), max(color)) AS (
    SELECT r.rank, count(a.later), CASE WHEN count(a.later) = 0 THEN 0::BIGINT END
    FROM ranked AS r LEFT JOIN arc AS a ON a.later = r.rank
    GROUP BY r.rank
    UNION
    (
        WITH
        ready AS MATERIALIZED (
            SELECT a.later AS rank, a.earlier
            FROM colored AS f JOIN arc AS a ON a.later = f.rank
            WHERE f.waiting = 0 AND f.color IS NULL
        ),
        taken AS MATERIALIZED (
            SELECT a.rank, r.color FROM ready AS a JOIN recurring.colored AS r ON r.rank = a.earlier
            UNION
            SELECT rank, -1 FROM ready
        )
        SELECT a.later, -1, NULL
        FROM colored AS f JOIN arc AS a ON a.earlier = f.rank
        WHERE f.color IS NOT NULL
        UNION ALL
        SELECT t.rank, 0, min(t.color + 1)
        FROM taken AS t
        WHERE NOT EXISTS (SELECT 1 FROM taken AS o WHERE o.rank = t.rank AND o.color = t.color + 1)
        GROUP BY t.rank
    )
)
SELECT r.v, c.color FROM colored AS c JOIN ranked AS r ON r.rank = c.rank
)"},
  {.name = "vertex_cover",
   .kind = GraphFunctionKind::VERTEX,
   .parameters = {{.name = "seed", .type = "bigint", .default_value = "0"}},
   .results = {{.name = "in_cover", .type = "boolean"}},
   .description = "Whether the vertex belongs to a small set of vertices that "
                  "touches every edge",
   .query = R"(
WITH RECURSIVE
looped AS (
    SELECT DISTINCT src AS v FROM edge WHERE src = dst
),
pair AS (
    SELECT DISTINCT least(src, dst) AS a, greatest(src, dst) AS b
    FROM edge
    WHERE src <> dst AND src NOT IN (SELECT v FROM looped) AND dst NOT IN (SELECT v FROM looped)
),
step(a, b, place, chosen) AS (
    SELECT a, b, row_number() OVER (ORDER BY hash(hash(seed::BIGINT, a, b)), a, b), false FROM pair
    UNION ALL
    (
        WITH matched AS (
            SELECT v, place
            FROM (
                SELECT v, min(place) AS place
                FROM (
                    SELECT a AS v, place FROM step WHERE NOT chosen
                    UNION ALL
                    SELECT b, place FROM step WHERE NOT chosen
                )
                GROUP BY v
            )
            QUALIFY count(*) OVER (PARTITION BY place) = 2
        )
        SELECT s.a, s.b, s.place, x.v IS NOT NULL
        FROM step AS s
        LEFT JOIN matched AS x ON x.v = s.a
        LEFT JOIN matched AS y ON y.v = s.b
        WHERE NOT s.chosen AND (x.place = s.place OR x.v IS NULL AND y.v IS NULL)
    )
),
ranked AS (
    SELECT vertex.v, row_number() OVER (ORDER BY m.v IS NOT NULL, hash(hash(seed::BIGINT, vertex.v)), vertex.v) AS place
    FROM vertex LEFT JOIN (SELECT unnest([a, b]) AS v FROM step WHERE chosen) AS m USING (v)
),
later AS (
    SELECT least(a.place, b.place) AS earlier, greatest(a.place, b.place) AS place
    FROM pair AS p JOIN ranked AS a ON a.v = p.a JOIN ranked AS b ON b.v = p.b
),
decided(place, waiting, left_out) USING KEY (place) AS (
    SELECT r.place, count(l.earlier), CASE WHEN count(l.earlier) = 0 THEN true END
    FROM ranked AS r LEFT JOIN later AS l ON l.place = r.place
    GROUP BY r.place
    UNION
    SELECT
        r.place,
        r.waiting - s.settled,
        CASE WHEN s.needed THEN false WHEN r.waiting = s.settled THEN true END
    FROM (
        SELECT l.place, count(*) AS settled, bool_or(d.left_out) AS needed
        FROM decided AS d JOIN later AS l ON l.earlier = d.place
        WHERE d.left_out IS NOT NULL
        GROUP BY l.place
    ) AS s
    JOIN recurring.decided AS r ON r.place = s.place
    WHERE r.left_out IS NULL
)
SELECT r.v, NOT d.left_out OR l.v IS NOT NULL AS in_cover
FROM ranked AS r JOIN decided AS d USING (place) LEFT JOIN looped AS l ON l.v = r.v
)"},
};

}  // namespace

void RegisterGraphStructure(BuiltinFunctions& builtins) {
  for (const auto& function : kGraphStructure) {
    builtins.AddGraphFunction(function);
  }
}

}  // namespace duckdb
