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

#include "server/optimizer/rule/distinct_aggregate.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/aggregate.hpp"

namespace duckdb {

std::unique_ptr<Expression> DistinctAggregateOptimizer::Apply(
  ClientContext& context, BoundAggregateExpression& aggr, bool& changes_made) {
  if (!aggr.IsDistinct()) {
    // no DISTINCT defined
    return nullptr;
  }
  if (aggr.Function().GetDistinctDependent() ==
      AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT) {
    // not a distinct-sensitive aggregate but we have an DISTINCT modifier -
    // remove it
    aggr.GetAggregateTypeMutable() = AggregateType::NON_DISTINCT;
    changes_made = true;
    return nullptr;
  }
  return nullptr;
}

std::unique_ptr<Expression> DistinctAggregateOptimizer::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& aggr = downCast<BoundAggregateExpression>(bindings[0].get());
  return Apply(rewriter.context, aggr, changes_made);
}

std::unique_ptr<Expression> DistinctWindowedOptimizer::Apply(
  ClientContext& context, BoundWindowExpression& wexpr, bool& changes_made) {
  if (!wexpr.Distinct()) {
    // no DISTINCT defined
    return nullptr;
  }
  if (!wexpr.AggregateFunction()) {
    // not an aggregate
    return nullptr;
  }
  if (wexpr.AggregateFunction()->GetDistinctDependent() ==
      AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT) {
    // not a distinct-sensitive aggregate but we have an DISTINCT modifier -
    // remove it
    wexpr.DistinctMutable() = false;
    changes_made = true;
    return nullptr;
  }
  return nullptr;
}

std::unique_ptr<Expression> DistinctWindowedOptimizer::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& wexpr = downCast<BoundWindowExpression>(bindings[0].get());
  return Apply(rewriter.context, wexpr, changes_made);
}

}  // namespace duckdb
