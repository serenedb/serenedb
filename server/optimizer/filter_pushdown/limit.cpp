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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/empty_result.hpp"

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
