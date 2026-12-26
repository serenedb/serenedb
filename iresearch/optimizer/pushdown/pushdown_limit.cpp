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

#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownLimit(
  std::unique_ptr<LogicalOperator> op) {
  auto& limit = downCast<LogicalLimit>(*op);

  if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
      limit.limit_val.GetConstantValue() == 0) {
    return std::make_unique<LogicalEmptyResult>(std::move(op));
  }

  return FinishPushdown(std::move(op));
}

}  // namespace duckdb
