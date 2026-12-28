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

#include <limits>

#include "iresearch/optimizer/compressed_materialization.hpp"
#include "iresearch/optimizer/partitioned_execution.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void CompressedMaterialization::CompressOrder(
  std::unique_ptr<LogicalOperator>& op) {
  auto& order = *op;
  const auto is_top_n = order.type == LogicalOperatorType::LOGICAL_TOP_N;
  auto& orders = is_top_n ? downCast<LogicalTopN>(order).orders
                          : downCast<LogicalOrder>(order).orders;

  // Find all bindings referenced by non-colref expressions in the order nodes
  // These are excluded from compression by projection
  // But we can try to compress the expression directly
  column_binding_set_t referenced_bindings;
  for (auto& bound_order : orders) {
    auto& order_expression = *bound_order.expression;
    if (order_expression.GetExpressionType() ==
        ExpressionType::BOUND_COLUMN_REF) {
      continue;  // Will be compressed generically
    }

    // Mark the bindings referenced by the non-colref expression so they won't
    // be modified
    GetReferencedBindings(order_expression, referenced_bindings);
  }
  optional_idx kept_key;
  if (is_top_n) {
    if (downCast<LogicalTopN>(order).dynamic_filter) {
      kept_key = 0;
    }
  } else if (auto& sort = downCast<LogicalOrder>(order);
             PartitionedExecution::SplitsWithin(
               context, sort, std::numeric_limits<idx_t>::max())) {
    kept_key = sort.split->key;
  }
  if (kept_key.IsValid()) {
    GetReferencedBindings(*orders[kept_key.GetIndex()].expression,
                          referenced_bindings);
  }

  // Create info for compression
  CompressedMaterializationInfo info(*op, {0}, referenced_bindings);

  // Create binding mapping
  const auto bindings = order.GetColumnBindings();
  const auto& types = order.types;
  D_ASSERT(bindings.size() == types.size());
  for (idx_t col_idx = 0; col_idx < bindings.size(); col_idx++) {
    // Order does not change bindings, input binding is output binding
    info.binding_map.emplace(bindings[col_idx],
                             CMBindingInfo(bindings[col_idx], types[col_idx]));
  }

  // Now try to compress
  if (CreateProjections(op, info)) {
    UpdateOrderStats(orders);
  }
}

void CompressedMaterialization::UpdateOrderStats(
  std::vector<BoundOrderByNode>& orders) {
  for (auto& bound_order : orders) {
    auto& order_expression = *bound_order.expression;
    if (order_expression.GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {
      continue;
    }
    auto& colref = downCast<BoundColumnRefExpression>(order_expression);
    auto it = statistics_map.find(colref.Binding());
    if (it != statistics_map.end() && it->second) {
      bound_order.stats = it->second->ToUnique();
    }
  }
}

}  // namespace duckdb
