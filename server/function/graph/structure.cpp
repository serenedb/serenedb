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
};

}  // namespace

void RegisterGraphStructure(BuiltinFunctions& builtins) {
  for (const auto& function : kGraphStructure) {
    builtins.AddGraphFunction(function);
  }
}

}  // namespace duckdb
