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

#include "server/planner/operator/set_operation.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"

namespace duckdb {

LogicalSetOperation::LogicalSetOperation(TableIndex table_index,
                                         idx_t column_count,
                                         LogicalOperatorType type,
                                         bool setop_all,
                                         bool allow_out_of_order)
  : LogicalOperator(type),
    setop_all(setop_all),
    allow_out_of_order(allow_out_of_order),
    table_index(table_index),
    column_count(column_count) {}

LogicalSetOperation::LogicalSetOperation(
  TableIndex table_index, idx_t column_count,
  std::vector<std::unique_ptr<LogicalOperator>> children_p,
  LogicalOperatorType type, bool setop_all, bool allow_out_of_order)
  : LogicalOperator(type),
    setop_all(setop_all),
    allow_out_of_order(allow_out_of_order),
    table_index(table_index),
    column_count(column_count) {
  D_ASSERT(type == LogicalOperatorType::LOGICAL_UNION ||
           type == LogicalOperatorType::LOGICAL_EXCEPT ||
           type == LogicalOperatorType::LOGICAL_INTERSECT);
  children = std::move(children_p);
}

LogicalSetOperation::LogicalSetOperation(
  TableIndex table_index, idx_t column_count,
  std::unique_ptr<LogicalOperator> top, std::unique_ptr<LogicalOperator> bottom,
  LogicalOperatorType type, bool setop_all, bool allow_out_of_order)
  : LogicalOperator(type),
    setop_all(setop_all),
    allow_out_of_order(allow_out_of_order),
    table_index(table_index),
    column_count(column_count) {
  D_ASSERT(type == LogicalOperatorType::LOGICAL_UNION ||
           type == LogicalOperatorType::LOGICAL_EXCEPT ||
           type == LogicalOperatorType::LOGICAL_INTERSECT);
  children.push_back(std::move(top));
  children.push_back(std::move(bottom));
}

std::vector<TableIndex> LogicalSetOperation::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalSetOperation::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

}  // namespace duckdb
