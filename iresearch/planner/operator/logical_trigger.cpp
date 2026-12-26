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

#include "iresearch/planner/operator/logical_trigger.hpp"

namespace duckdb {

LogicalTrigger::LogicalTrigger(CorrelatedColumns correlated_columns_p)
  : LogicalOperator(LogicalOperatorType::LOGICAL_TRIGGER),
    correlated_columns(std::move(correlated_columns_p)) {}

std::vector<ColumnBinding> LogicalTrigger::GetColumnBindings() {
  return GetDerivedColumnBindings();
}

void LogicalTrigger::ResolveTypes() { types = children[0]->types; }

}  // namespace duckdb
