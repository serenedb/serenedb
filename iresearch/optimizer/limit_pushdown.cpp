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

#include "iresearch/optimizer/limit_pushdown.hpp"

#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

bool LimitPushdown::CanOptimize(duckdb::LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_LIMIT &&
      op.children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& limit = downCast<LogicalLimit>(op);

    if (limit.offset_val.Type() == LimitNodeType::EXPRESSION_PERCENTAGE ||
        limit.offset_val.Type() == LimitNodeType::EXPRESSION_VALUE) {
      // Offset cannot be an expression
      return false;
    }

    if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
        limit.limit_val.GetConstantValue() < 8192) {
      // Push down only when limit value is smaller than 8192.
      // when physical_limit is introduced, it will end a parallel pipeline
      // restrict the limit value to be small so that remaining operations run
      // fast without parallelization.
      if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE &&
          limit.offset_val.GetConstantValue() > 0) {
        // If we push the limit below the projection, the offset rows are
        // discarded before the projection runs, so a volatile expression
        // produces different values for the rows we keep.
        auto& projection = downCast<LogicalProjection>(*op.children[0]);
        for (auto& expr : projection.expressions) {
          if (expr->IsVolatile()) {
            return false;
          }
        }
      }
      return true;
    }
  }
  return false;
}

std::unique_ptr<LogicalOperator> LimitPushdown::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  if (CanOptimize(*op)) {
    auto projection = std::move(op->children[0]);
    op->children[0] = std::move(projection->children[0]);
    projection->SetEstimatedCardinality(op->estimated_cardinality);
    projection->children[0] = std::move(op);
    std::swap(projection, op);
  }
  for (auto& child : op->children) {
    child = Optimize(std::move(child));
  }
  return op;
}

}  // namespace duckdb
