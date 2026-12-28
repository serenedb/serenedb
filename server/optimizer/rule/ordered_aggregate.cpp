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

#include "server/optimizer/rule/ordered_aggregate.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/aggregate_rewrite.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/operator/aggregate.hpp"

namespace duckdb {

std::unique_ptr<Expression> OrderedAggregateOptimizer::Apply(
  ClientContext& context, BoundAggregateExpression& aggr,
  std::vector<std::unique_ptr<Expression>>& groups,
  optional_ptr<std::vector<GroupingSet>> grouping_sets, bool& changes_made) {
  if (!aggr.GetOrderBys()) {
    // no ORDER BYs defined
    return nullptr;
  }
  if (aggr.Function().GetOrderDependent() ==
        AggregateOrderDependent::NOT_ORDER_DEPENDENT &&
      absl::c_none_of(aggr.GetOrderBys()->orders,
                      [](const BoundOrderByNode& order) {
                        return order.expression->IsVolatile();
                      })) {
    // not an order dependent aggregate but we have an ORDER BY clause - remove
    // it
    aggr.GetOrderBysMutable().reset();
    changes_made = true;
    return nullptr;
  }

  // Remove unnecessary ORDER BY clauses and return if nothing remains
  if (aggr.GetOrderBysMutable()->Simplify(groups, grouping_sets)) {
    aggr.GetOrderBysMutable().reset();
    changes_made = true;
    return nullptr;
  }

  AggregateRewriteInput input(context, aggr);
  auto rewrite = TryDirectAggregateRewrite(input);
  changes_made |= rewrite != nullptr;
  return rewrite;
}

std::unique_ptr<Expression> OrderedAggregateOptimizer::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& aggr = downCast<BoundAggregateExpression>(bindings[0].get());

  // only apply to LogicalAggregate nodes
  if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return nullptr;
  }
  // don't rewrite state-export aggregates - the rewrite would lose the
  // STATE_EXPORT mode
  if (aggr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT) {
    return nullptr;
  }

  return Apply(rewriter.context, aggr, downCast<LogicalAggregate>(op).groups,
               downCast<LogicalAggregate>(op).grouping_sets, changes_made);
}

}  // namespace duckdb
