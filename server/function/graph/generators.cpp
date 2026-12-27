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

constexpr BuiltinMacro kGenerators[] = {
  {.name = "kronecker_graph",
   .parameters = {{.name = "scale", .type = "bigint"},
                  {.name = "edges_per_vertex",
                   .type = "bigint",
                   .default_value = "16"},
                  {.name = "a", .type = "double", .default_value = "0.57"},
                  {.name = "b", .type = "double", .default_value = "0.19"},
                  {.name = "c", .type = "double", .default_value = "0.19"},
                  {.name = "seed", .type = "bigint", .default_value = "0"}},
   .query = R"(
WITH
shape AS (
    SELECT
        levels,
        (levels + 1) // 2 AS half,
        (1::BIGINT << levels) - 1 AS mask,
        list_transform([1, 2, 3, 4], lambda i: (hash(hash(seed::BIGINT, 0, i)) >> 33)::BIGINT | 1) AS keys
    FROM (
        SELECT
            CASE
                WHEN scale IS NULL OR scale NOT BETWEEN 0 AND 31 THEN error('scale must be between 0 and 31')
                WHEN edges_per_vertex IS NULL OR edges_per_vertex < 0 THEN error('edges_per_vertex must be 0 or more')
                WHEN least(a, b, c) < 0 OR a + b + c > 1 + 1e-9 OR a IS NULL OR b IS NULL OR c IS NULL
                    THEN error('a, b and c must be 0 or more and add up to at most 1')
                ELSE scale
            END::INTEGER AS levels
    )
),
cell AS (
    SELECT coalesce(list_sum(list_transform(
        list_transform(
            generate_series(1, levels),
            lambda level: (hash(hash(seed::BIGINT, i, level)) >> 11)::DOUBLE / 9007199254740992
        ),
        lambda draw, level: CASE
            WHEN draw < a THEN 0
            WHEN draw < a + b THEN 1
            WHEN draw < a + b + c THEN 4294967296
            ELSE 4294967297
        END::BIGINT << (level - 1)
    )), 0)::BIGINT AS cell, half, mask, keys
    FROM generate_series(1, (SELECT ((mask + 1) * edges_per_vertex)::BIGINT FROM shape)) AS s(i)
    CROSS JOIN shape
)
SELECT
    list_reduce(keys, lambda v, key: (xor(v, v >> half) * key + key // 2) & mask, cell >> 32) AS source,
    list_reduce(keys, lambda v, key: (xor(v, v >> half) * key + key // 2) & mask, cell & 4294967295) AS target
FROM cell
)",
   .description =
     "The edges of a Kronecker graph (R-MAT), as in the Graph500 benchmark"},
  {.name = "preferential_attachment_graph",
   .parameters = {{.name = "vertices", .type = "bigint"},
                  {.name = "edges_per_vertex", .type = "bigint"},
                  {.name = "seed", .type = "bigint", .default_value = "0"}},
   .query = R"(
WITH RECURSIVE
shape AS (
    SELECT
        CASE
            WHEN edges_per_vertex IS NULL OR edges_per_vertex < 1 THEN error('edges_per_vertex must be 1 or more')
            WHEN vertices IS NULL OR vertices <= edges_per_vertex THEN error('vertices must be more than edges_per_vertex')
            ELSE edges_per_vertex
        END::BIGINT AS m,
        (vertices - edges_per_vertex)::BIGINT * edges_per_vertex AS edges
),
copy(edge, hop, place, m) AS (
    SELECT
        edge,
        0,
        CASE WHEN edge < m THEN 1 ELSE (hash(hash(seed::BIGINT, edge, 0)) >> 1)::BIGINT % (2 * (edge - edge % m)) END,
        m
    FROM generate_series(0, (SELECT edges - 1 FROM shape)) AS s(edge) CROSS JOIN shape
    UNION ALL
    SELECT
        edge,
        hop + 1,
        (hash(hash(seed::BIGINT, place // 2, 0)) >> 1)::BIGINT % (2 * (place // 2 - place // 2 % m)),
        m
    FROM copy
    WHERE place % 2 = 1 AND place // 2 >= m
),
copied AS (
    SELECT
        edge,
        least(edge + 1, m + edge // m) AS src,
        CASE WHEN place % 2 = 1 THEN 0 ELSE least(place // 2 + 1, m + place // 2 // m) END AS dst
    FROM copy
    WHERE place % 2 = 0 OR place // 2 < m
),
redrawn(what, id, value) USING KEY (what, id) AS (
    SELECT DISTINCT 'draws', src, 2 * m
    FROM (SELECT src FROM copied GROUP BY src, dst HAVING count(*) > 1) CROSS JOIN shape
    UNION
    (
        WITH
        state AS MATERIALIZED (SELECT what, id, value FROM recurring.redrawn),
        pending AS (
            SELECT src, max(draws) AS draws
            FROM (
                SELECT id AS src, value AS draws FROM state WHERE what = 'draws'
                UNION ALL
                SELECT c.m + c.edge // c.m, c.m
                FROM copy AS c JOIN redrawn AS r ON c.place = 2 * r.id + 1
                WHERE r.what = 'dst' AND c.hop = 0 AND c.place % 2 = 1
            )
            GROUP BY src
        ),
        draw AS (
            SELECT
                src,
                draws,
                number,
                m,
                (hash(hash(seed::BIGINT, (src - m) * m + number % m, number // m)) >> 1)::BIGINT % (2 * m * (src - m)) AS place
            FROM (SELECT src, draws, unnest(range(draws)) AS number FROM pending) CROSS JOIN shape
        ),
        found AS (
            SELECT
                d.src,
                d.draws,
                d.number,
                d.m,
                CASE WHEN d.place % 2 = 0 THEN c.src ELSE c.dst END AS before,
                CASE WHEN d.place % 2 = 0 THEN c.src ELSE coalesce(s.value, c.dst) END AS dst
            FROM draw AS d
            JOIN copied AS c ON c.edge = d.place // 2
            LEFT JOIN state AS s ON s.what = 'dst' AND s.id = d.place // 2
        ),
        ranked AS (
            SELECT *, row_number() OVER (PARTITION BY src, dst ORDER BY number) = 1 AS fresh
            FROM found
        ),
        filled AS (
            SELECT
                src,
                draws,
                number,
                m,
                before,
                CASE WHEN fresh THEN dst ELSE spare[missing] END AS dst
            FROM (
                SELECT
                    *,
                    count(*) FILTER (WHERE NOT fresh) OVER (PARTITION BY src ORDER BY number) AS missing,
                    list(dst) FILTER (WHERE fresh AND number >= m) OVER (
                        PARTITION BY src ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                    ) AS spare
                FROM ranked
            )
            WHERE number < m
        )
        SELECT
            CASE WHEN f.dst IS NULL THEN 'draws' ELSE 'dst' END,
            CASE WHEN f.dst IS NULL THEN f.src ELSE (f.src - f.m) * f.m + f.number END,
            coalesce(f.dst, 2 * f.draws)
        FROM filled AS f
        LEFT JOIN state AS s ON s.what = 'dst' AND s.id = (f.src - f.m) * f.m + f.number
        WHERE f.dst IS DISTINCT FROM coalesce(s.value, f.before)
    )
)
SELECT c.src AS source, coalesce(r.value, c.dst) AS target
FROM copied AS c LEFT JOIN (SELECT id, value FROM redrawn WHERE what = 'dst') AS r ON r.id = c.edge
)",
   .description = "The edges of a random graph with preferential attachment "
                  "(Barabasi-Albert)"},
  {.name = "random_graph",
   .parameters =
     {{.name = "vertices", .type = "bigint"},
      {.name = "edges", .type = "bigint", .default_value = "NULL"},
      {.name = "probability", .type = "double", .default_value = "NULL"},
      {.name = "directed", .type = "boolean", .default_value = "false"},
      {.name = "seed", .type = "bigint", .default_value = "0"}},
   .query = R"(
WITH RECURSIVE
density AS (
    SELECT
        CASE
            WHEN vertices IS NULL OR vertices < 0 THEN error('vertices must be 0 or more')
            WHEN (edges IS NULL) = (probability IS NULL) THEN error('either edges or probability must be given')
            WHEN edges NOT BETWEEN 0 AND vertices::BIGINT * (vertices - 1) // CASE WHEN directed THEN 1 ELSE 2 END
                THEN error('edges must be between 0 and the number of pairs of vertices')
            WHEN probability NOT BETWEEN 0 AND 1 THEN error('probability must be between 0 and 1')
            ELSE vertices
        END::BIGINT AS n,
        n * (n - 1) // CASE WHEN directed THEN 1 ELSE 2 END AS pairs,
        coalesce(probability, least(1, (edges + 40 + sqrt(1600 + 80 * edges)) / greatest(pairs, 1)))::DOUBLE AS density
),
shape AS (
    SELECT
        n,
        CASE WHEN directed THEN n - 1 ELSE n - 1 + n % 2 END AS width,
        pairs,
        CASE WHEN density = 1 THEN '-Infinity' WHEN density < 1e-8 THEN -density ELSE ln(1 - density) END AS log_skip,
        CASE WHEN density * pairs > 0 THEN ceil(least(pairs, 4 / density))::BIGINT ELSE 0 END AS block_size
    FROM density
),
jump(block, step, pair) AS (
    SELECT block, 0, (block - 1) * block_size - 1
    FROM generate_series(1, (
        SELECT CASE WHEN block_size > 0 THEN (pairs + block_size - 1) // block_size ELSE 0 END FROM shape
    )) AS s(block)
    CROSS JOIN shape
    UNION ALL
    SELECT block, step, pair
    FROM (
        SELECT
            block,
            step + 1 AS step,
            pair + 1 + floor(least(
                pairs,
                ln(1 - (hash(hash(seed::BIGINT, block, step)) >> 11)::DOUBLE / 9007199254740992) / log_skip
            ))::BIGINT AS pair,
            least(block * block_size, pairs) AS stop
        FROM jump CROSS JOIN shape
    )
    WHERE pair < stop
),
chosen AS (
    SELECT pair
    FROM jump
    WHERE step > 0
    QUALIFY edges IS NULL OR row_number() OVER (ORDER BY hash(hash(seed::BIGINT, block, -step)), block, step) <= edges
)
SELECT
    CASE WHEN directed THEN a WHEN b < n - 1 - a THEN b ELSE b - (n - 1 - a) END AS source,
    CASE WHEN directed THEN b + (b >= a)::BIGINT WHEN b < n - 1 - a THEN n - 1 - a ELSE a + n % 2 END AS target
FROM (SELECT n, pair // width AS a, pair % width AS b FROM chosen CROSS JOIN shape)
)",
   .description = "The edges of a random graph (Erdos-Renyi)"},
  {.name = "small_world_graph",
   .parameters = {{.name = "vertices", .type = "bigint"},
                  {.name = "degree", .type = "bigint"},
                  {.name = "probability", .type = "double"},
                  {.name = "seed", .type = "bigint", .default_value = "0"}},
   .query = R"(
WITH RECURSIVE
shape AS (
    SELECT
        CASE
            WHEN vertices IS NULL OR vertices < 0 THEN error('vertices must be 0 or more')
            WHEN degree IS NULL OR degree < 0 OR degree % 2 = 1 THEN error('degree must be an even number, 0 or more')
            WHEN degree >= greatest(vertices, 1) THEN error('degree must be less than vertices')
            WHEN probability IS NULL OR probability NOT BETWEEN 0 AND 1 THEN error('probability must be between 0 and 1')
            ELSE vertices
        END::BIGINT AS n,
        (degree // 2)::BIGINT AS reach,
        CASE WHEN degree < vertices - 1 THEN probability ELSE 0 END::DOUBLE AS share
),
ring AS (
    SELECT
        place,
        (place - 1) % n AS src,
        (place - 1) // n + 1 AS hop,
        (hash(hash(seed::BIGINT, place, 0)) >> 11)::DOUBLE / 9007199254740992 < share AS moves
    FROM generate_series(1, (SELECT n * reach FROM shape)) AS s(place) CROSS JOIN shape
),
moved(place, attempt, dst, pair) USING KEY (place) AS (
    SELECT place, 0, 0::BIGINT, NULL::BIGINT FROM ring WHERE moves
    UNION
    SELECT
        place,
        attempt,
        dst,
        CASE
            WHEN attempt > 100 OR dst <> src AND (
                occupant IS NULL
                OR occupant < place AND (hash(hash(seed::BIGINT, occupant, 0)) >> 11)::DOUBLE / 9007199254740992 < share
            ) THEN least(src, dst) * n + greatest(src, dst)
        END AS pair
    FROM (
        SELECT
            place,
            attempt,
            src,
            dst,
            n,
            share,
            CASE
                WHEN (dst - src + n) % n BETWEEN 1 AND reach THEN ((dst - src + n) % n - 1) * n + src + 1
                WHEN (src - dst + n) % n BETWEEN 1 AND reach THEN ((src - dst + n) % n - 1) * n + dst + 1
            END AS occupant
        FROM (
            SELECT
                place,
                attempt + 1 AS attempt,
                (place - 1) % n AS src,
                CASE
                    WHEN attempt < 100 THEN (hash(hash(seed::BIGINT, place, attempt + 1)) >> 1)::BIGINT % n
                    ELSE ((place - 1) % n + (place - 1) // n + 1) % n
                END AS dst,
                n,
                reach,
                share
            FROM (
                SELECT place, attempt FROM moved WHERE pair IS NULL
                UNION ALL
                SELECT unnest(places[2:]), unnest(attempts[2:])
                FROM (
                    SELECT list(place ORDER BY place) AS places, list(attempt ORDER BY place) AS attempts
                    FROM recurring.moved
                    WHERE pair IS NOT NULL
                    GROUP BY pair
                    HAVING count(*) > 1
                )
            ) CROSS JOIN shape
        )
    )
)
SELECT src AS source, (src + hop) % n AS target FROM ring CROSS JOIN shape WHERE NOT moves
UNION ALL
SELECT (place - 1) % n, dst FROM moved CROSS JOIN shape
)",
   .description = "The edges of a small-world graph (Watts-Strogatz)"},
};

}  // namespace

void RegisterGenerators(BuiltinFunctions& builtins) {
  for (const auto& generator : kGenerators) {
    builtins.AddMacro(generator);
  }
}

}  // namespace duckdb
