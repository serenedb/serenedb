////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/constants.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Logical Operator Types
//===--------------------------------------------------------------------===//
enum class LogicalOperatorType : uint8_t {
  LOGICAL_INVALID = 0,
  LOGICAL_PROJECTION = 1,
  LOGICAL_FILTER = 2,
  LOGICAL_AGGREGATE_AND_GROUP_BY = 3,
  LOGICAL_WINDOW = 4,
  LOGICAL_UNNEST = 5,
  LOGICAL_LIMIT = 6,
  LOGICAL_ORDER_BY = 7,
  LOGICAL_TOP_N = 8,
  LOGICAL_COPY_TO_FILE = 10,
  LOGICAL_DISTINCT = 11,
  LOGICAL_SAMPLE = 12,
  LOGICAL_PIVOT = 14,
  LOGICAL_SECURE_VIEW = 16,

  // -----------------------------
  // Data sources
  // -----------------------------
  LOGICAL_GET = 25,
  LOGICAL_CHUNK_GET = 26,
  LOGICAL_DELIM_GET = 27,
  LOGICAL_EXPRESSION_GET = 28,
  LOGICAL_DUMMY_SCAN = 29,
  LOGICAL_EMPTY_RESULT = 30,
  LOGICAL_CTE_REF = 31,
  // -----------------------------
  // Joins
  // -----------------------------
  LOGICAL_JOIN = 50,
  LOGICAL_DELIM_JOIN = 51,
  LOGICAL_COMPARISON_JOIN = 52,
  LOGICAL_ANY_JOIN = 53,
  LOGICAL_CROSS_PRODUCT = 54,
  LOGICAL_POSITIONAL_JOIN = 55,
  LOGICAL_ASOF_JOIN = 56,
  LOGICAL_DEPENDENT_JOIN = 57,
  LOGICAL_LOOKUP_JOIN = 58,
  // -----------------------------
  // SetOps
  // -----------------------------
  LOGICAL_UNION = 75,
  LOGICAL_EXCEPT = 76,
  LOGICAL_INTERSECT = 77,
  LOGICAL_RECURSIVE_CTE = 78,
  LOGICAL_MATERIALIZED_CTE = 79,

  // -----------------------------
  // Updates
  // -----------------------------
  LOGICAL_INSERT = 100,
  LOGICAL_DELETE = 101,
  LOGICAL_UPDATE = 102,
  LOGICAL_MERGE_INTO = 103,
  LOGICAL_TRIGGER = 104,

  // -----------------------------
  // Schema
  // -----------------------------
  LOGICAL_COMMAND = 125,
  LOGICAL_FILL_TABLE = 126,
  LOGICAL_BUILD_INDEX = 127,
  LOGICAL_PRAGMA = 133,

  // -----------------------------
  // Explain
  // -----------------------------
  LOGICAL_EXPLAIN = 150,

  // -----------------------------
  // Helpers
  // -----------------------------
  LOGICAL_PREPARE = 175,
  LOGICAL_EXECUTE = 176,
  LOGICAL_SET = 179,
  LOGICAL_RESET = 181,

  LOGICAL_EXTENSION_OPERATOR = 255,
};

std::string_view LogicalOperatorToString(LogicalOperatorType type);

}  // namespace duckdb
