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

#include "server/planner/operator/limit.hpp"

#include <algorithm>

#include "iresearch/types/operator/add.hpp"

namespace duckdb {

optional_idx LogicalLimit::TotalRows() const {
  if (limit_val.Type() != LimitNodeType::CONSTANT_VALUE ||
      (offset_val.Type() != LimitNodeType::CONSTANT_VALUE &&
       offset_val.Type() != LimitNodeType::UNSET)) {
    return optional_idx();
  }
  idx_t total = limit_val.GetConstantValue();
  if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
      !TryAddOperator::Operation(total, offset_val.GetConstantValue(), total)) {
    return optional_idx();
  }
  return total;
}

idx_t LogicalLimit::EstimateCardinality(ClientContext& context) {
  auto child_cardinality = children[0]->EstimateCardinality(context);
  switch (limit_val.Type()) {
    case LimitNodeType::CONSTANT_VALUE:
      child_cardinality =
        std::min(child_cardinality, limit_val.GetConstantValue());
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

}  // namespace duckdb
