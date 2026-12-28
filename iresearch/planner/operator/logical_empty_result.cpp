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

#include "iresearch/planner/operator/logical_empty_result.hpp"

namespace duckdb {

LogicalEmptyResult::LogicalEmptyResult(std::unique_ptr<LogicalOperator> op)
  : LogicalOperator(LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
  this->bindings = op->GetColumnBindings();

  op->ResolveOperatorTypes();
  this->return_types = op->types;
}

LogicalEmptyResult::LogicalEmptyResult(std::vector<LogicalType> return_types_p,
                                       std::vector<ColumnBinding> bindings_p)
  : LogicalOperator(LogicalOperatorType::LOGICAL_EMPTY_RESULT),
    return_types(std::move(return_types_p)),
    bindings(std::move(bindings_p)) {}

LogicalEmptyResult::LogicalEmptyResult()
  : LogicalOperator(LogicalOperatorType::LOGICAL_EMPTY_RESULT) {}

}  // namespace duckdb
