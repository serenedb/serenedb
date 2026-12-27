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
};

}  // namespace

void RegisterGenerators(BuiltinFunctions& builtins) {
  for (const auto& generator : kGenerators) {
    builtins.AddMacro(generator);
  }
}

}  // namespace duckdb
