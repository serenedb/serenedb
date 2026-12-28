////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <vector>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class OptimizerType : uint32_t {
  INVALID = 0,
  EXPRESSION_REWRITER = 1,
  FILTER_PULLUP = 2,
  FILTER_PUSHDOWN = 3,
  EMPTY_RESULT_PULLUP = 4,
  CTE_FILTER_PUSHER = 5,
  REGEX_RANGE = 6,
  IN_CLAUSE = 7,
  JOIN_ORDER = 8,
  DOMAIN_ELIMINATION = 9,
  UNNEST_REWRITER = 10,
  UNUSED_COLUMNS = 11,
  STATISTICS_PROPAGATION = 12,
  COMMON_SUBEXPRESSIONS = 13,
  COMMON_AGGREGATE = 14,
  COLUMN_LIFETIME = 15,
  BUILD_SIDE_PROBE_SIDE = 16,
  LIMIT_PUSHDOWN = 17,
  TOP_N = 18,
  COMPRESSED_MATERIALIZATION = 19,
  DUPLICATE_GROUPS = 20,
  REORDER_FILTER = 21,
  SAMPLING_PUSHDOWN = 22,
  JOIN_FILTER_PUSHDOWN = 23,
  MATERIALIZED_CTE = 25,
  AGGREGATE_FUNCTION_REWRITER = 26,
  LATE_MATERIALIZATION = 27,
  CTE_INLINING = 28,
  ROW_GROUP_PRUNER = 29,
  TOP_N_WINDOW_ELIMINATION = 30,
  COMMON_SUBPLAN = 31,
  JOIN_ELIMINATION = 32,
  WINDOW_SELF_JOIN = 33,
  PROJECTION_PULLUP = 34,
  OUTER_JOIN_SIMPLIFICATION = 35,
  ROW_NUMBER_REWRITER = 36,
  PARTITIONED_EXECUTION = 37,
  PARTIAL_AGGREGATE_PUSHDOWN = 38,
  REMOTE_PUSHDOWN = 39,
  GROUPING_SETS = 40,
  TYPE_PUSHDOWN = 41,
  SCALAR_FN_PUSHDOWN = 42,
  DISTINCT_AGGREGATE_REWRITE = 43,
  AGGREGATE_REUSE = 44,
  PROJECTION_PLACEMENT = 45,
  REDUNDANT_ORDER_KEYS = 46,
  SEARCH_CONSTANT_FOLDING = 47,
  SEARCH_CALL_REWRITE = 48,
  SEARCH_SCAN_FINISH = 49,
  POSTGRES_PUSHDOWN = 50,
  SPATIAL_JOIN = 51,
  CLICKHOUSE_PUSHDOWN = 52,
  SEMI_JOIN_REDUCTION = 53,
};

std::string_view OptimizerTypeToString(OptimizerType type);
OptimizerType OptimizerTypeFromString(std::string_view str);
std::vector<std::string> ListAllOptimizers();

}  // namespace duckdb
