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

#include "server/planner/operator/empty_result.hpp"

namespace duckdb {

LogicalEmptyResult::LogicalEmptyResult(std::unique_ptr<LogicalOperator> op)
  : LogicalOperator(LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
  this->bindings = op->GetColumnBindings();

  op->ResolveOperatorTypes();
  this->return_types = op->types;
}

}  // namespace duckdb
