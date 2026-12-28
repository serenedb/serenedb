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

#include "server/planner/binder.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class LogicalCTE : public LogicalOperator {
 public:
  explicit LogicalCTE(
    LogicalOperatorType logical_type = LogicalOperatorType::LOGICAL_INVALID)
    : LogicalOperator(logical_type) {}

 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_INVALID;

 public:
  explicit LogicalCTE(
    Identifier ctename_p, TableIndex table_index, idx_t column_count,
    std::unique_ptr<LogicalOperator> top,
    std::unique_ptr<LogicalOperator> bottom,
    LogicalOperatorType logical_type = LogicalOperatorType::LOGICAL_INVALID)
    : LogicalOperator(logical_type),
      ctename(std::move(ctename_p)),
      table_index(table_index),
      column_count(column_count) {
    children.push_back(std::move(top));
    children.push_back(std::move(bottom));
  }

  Identifier ctename;
  TableIndex table_index;
  idx_t column_count;
  CorrelatedColumns correlated_columns;
};

}  // namespace duckdb
