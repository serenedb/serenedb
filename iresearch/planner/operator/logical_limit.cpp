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

#include "iresearch/planner/operator/logical_limit.hpp"

namespace duckdb {

LogicalLimit::LogicalLimit(BoundLimitNode limit_val, BoundLimitNode offset_val)
  : LogicalOperator(LogicalOperatorType::LOGICAL_LIMIT),
    limit_val(std::move(limit_val)),
    offset_val(std::move(offset_val)) {}

std::vector<ColumnBinding> LogicalLimit::GetColumnBindings() {
  return GetDerivedColumnBindings();
}

idx_t LogicalLimit::EstimateCardinality(ClientContext& context) {
  auto child_cardinality = children[0]->EstimateCardinality(context);
  switch (limit_val.Type()) {
    case LimitNodeType::CONSTANT_VALUE:
      if (limit_val.GetConstantValue() < child_cardinality) {
        child_cardinality = limit_val.GetConstantValue();
      }
      break;
    case LimitNodeType::CONSTANT_PERCENTAGE:
      child_cardinality =
        idx_t(double(child_cardinality) * limit_val.GetConstantPercentage());
      break;
    default:
      break;
  }
  return child_cardinality;
}

void LogicalLimit::ResolveTypes() { types = children[0]->types; }

}  // namespace duckdb
