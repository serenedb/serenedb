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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Physical Operator Types
//===--------------------------------------------------------------------===//
enum class PhysicalOperatorType : uint8_t {
  INVALID,
  ORDER_BY,
  LIMIT,
  STREAMING_LIMIT,
  LIMIT_PERCENT,
  TOP_N,
  WINDOW,
  UNNEST,
  UNGROUPED_AGGREGATE,
  HASH_GROUP_BY,
  PERFECT_HASH_GROUP_BY,
  PARTITIONED_AGGREGATE,
  FILTER,
  PROJECTION,
  COPY_TO_FILE,
  BATCH_COPY_TO_FILE,
  RESERVOIR_SAMPLE,
  STREAMING_SAMPLE,
  STREAMING_WINDOW,
  PIVOT,

  // -----------------------------
  // Scans
  // -----------------------------
  TABLE_SCAN,
  DUMMY_SCAN,
  COLUMN_DATA_SCAN,
  CHUNK_SCAN,
  RECURSIVE_CTE_SCAN,
  RECURSIVE_RECURRING_CTE_SCAN,
  CTE_SCAN,
  EXPRESSION_SCAN,
  POSITIONAL_SCAN,
  // -----------------------------
  // Joins
  // -----------------------------
  BLOCKWISE_NL_JOIN,
  NESTED_LOOP_JOIN,
  HASH_JOIN,
  CROSS_PRODUCT,
  PIECEWISE_MERGE_JOIN,
  IE_JOIN,
  POSITIONAL_JOIN,
  ASOF_JOIN,
  RECURSIVE_KEY_JOIN,
  LOOKUP_JOIN,
  SPATIAL_JOIN,
  // -----------------------------
  // SetOps
  // -----------------------------
  UNION,
  RECURSIVE_CTE,
  RECURSIVE_KEY_CTE,
  CTE,

  // -----------------------------
  // Updates
  // -----------------------------
  MERGE_INTO,
  MERGE_ACTION_SOURCE,
  TABLE_WRITE,
  REMOTE_WRITE,
  REMOTE_ROWS,
  BUILD_INDEX,
  MERGE_WORK,

  // -----------------------------
  // Helpers
  // -----------------------------
  EXPLAIN_ANALYZE,
  EMPTY_RESULT,
  EXECUTE,
  PREPARE,
  PRAGMA,
  SET,
  SET_VARIABLE,
  INOUT_FUNCTION,
  RESULT_COLLECTOR,
  RESET,
  VERIFY_VECTOR,
  SECURE_VIEW,
  COMMAND,
};

std::string_view PhysicalOperatorToString(PhysicalOperatorType type);

}  // namespace duckdb
