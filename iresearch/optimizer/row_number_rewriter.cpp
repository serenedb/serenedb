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

#include "iresearch/optimizer/row_number_rewriter.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_window.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static bool HasVolatile(
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  return absl::c_any_of(expressions, [](const auto& expression) {
    return expression && expression->IsVolatile();
  });
}

static bool DependsOnInputOrder(const std::unique_ptr<Expression>& expression) {
  const auto& aggregate = downCast<BoundAggregateExpression>(*expression);
  return aggregate.Function().GetOrderDependent() ==
           AggregateOrderDependent::ORDER_DEPENDENT &&
         !aggregate.GetOrderBys();
}

static bool ShowsInputOrder(LogicalOperator& op,
                            const bool shows_output_order) {
  if (HasVolatile(op.expressions)) {
    return true;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
    case LogicalOperatorType::LOGICAL_UNION:
      return shows_output_order;
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N:
    case LogicalOperatorType::LOGICAL_FILL_TABLE:
      return false;
    case LogicalOperatorType::LOGICAL_DISTINCT:
      return downCast<LogicalDistinct>(op).distinct_type !=
             DistinctType::DISTINCT;
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return absl::c_any_of(op.expressions, DependsOnInputOrder);
    case LogicalOperatorType::LOGICAL_INSERT: {
      const auto& insert = downCast<LogicalInsert>(op);
      return insert.return_chunk ||
             insert.action_type != OnConflictAction::THROW;
    }
    default:
      return true;
  }
}

bool RowNumberRewriter::CanOptimize(LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_WINDOW) {
    return false;
  }
  if (op.expressions.size() != 1) {
    return false;
  }

  auto& expression = op.expressions[0];
  if (expression->GetExpressionType() != ExpressionType::WINDOW_ROW_NUMBER) {
    return false;
  }
  auto& window_expr = downCast<BoundWindowExpression>(*expression);
  if (!window_expr.Partitions().empty() || !window_expr.OrderBy().empty() ||
      !window_expr.ArgOrders().empty()) {
    return false;
  }

  // Should be followed by a get
  auto& window_ch = op.children[0];
  if (window_ch->type != LogicalOperatorType::LOGICAL_GET) {
    return false;
  }

  auto& get = downCast<LogicalGet>(*window_ch);

  // only rewrite for a base-table scan: its virtual row_number column has SQL
  // window semantics (dense, over the visible rows of this scan). A table
  // function can also expose a row_number virtual column, but
  // with different (e.g. file-local) semantics, so mapping ROW_NUMBER() OVER ()
  // onto it would return the wrong values (issue #23586).
  if (!get.GetTable()) {
    return false;
  }

  // the virtual row_number column counts every visible row of the table,
  // which does not match row_number() over() when the scan drops some of them
  if (get.table_filters.HasFilters() || get.extra_info.sample_options ||
      !get.function.get_virtual_columns) {
    return false;
  }
  return get.function.get_virtual_columns(context, get.bind_data.get())
    .contains(COLUMN_IDENTIFIER_ROW_NUMBER);
}

std::unique_ptr<LogicalOperator> RowNumberRewriter::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  ColumnBindingReplacer replacer;
  LogicalOperator* root = op.get();
  op = RewritePlan(std::move(op), true, replacer);

  if (!replacer.replacement_bindings.empty()) {
    replacer.VisitOperator(*root);
  }

  return op;
}

std::unique_ptr<LogicalOperator> RowNumberRewriter::RewriteGet(
  std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer& replacer) {
  auto& window = downCast<LogicalWindow>(*op);
  auto& child = window.children[0];
  auto& get = downCast<LogicalGet>(*child);

  // Add virtual row_number column to the LogicalGet
  if (get.projection_ids.empty()) {
    get.projection_ids.reserve(get.GetColumnIds().size() + 1);
    for (const auto index :
         ProjectionIndex::GetIndexes(get.GetColumnIds().size())) {
      get.projection_ids.push_back(index);
    }
  }
  get.projection_ids.push_back(get.AddColumnId(COLUMN_IDENTIFIER_ROW_NUMBER));
  get.types.push_back(LogicalType::BIGINT);

  const auto child_bindings = get.GetColumnBindings();

  // Get the old window bindings before we remove the window operator
  const auto old_window_bindings = window.GetColumnBindings();

  // Map old window bindings to new get bindings
  for (idx_t i = 0; i < old_window_bindings.size(); i++) {
    ColumnBinding target_binding;
    if (i < child_bindings.size() - 1) {
      // Map existing columns through
      target_binding = child_bindings[i];
    } else {
      // Map the window expression to the virtual ROW_NUMBER column
      target_binding = child_bindings.back();
    }
    replacer.replacement_bindings.emplace_back(old_window_bindings[i],
                                               target_binding);
  }

  replacer.stop_operator = child.get();
  return std::move(window.children[0]);
}

std::unique_ptr<LogicalOperator> RowNumberRewriter::RewritePlan(
  std::unique_ptr<LogicalOperator> op, const bool shows_output_order,
  ColumnBindingReplacer& replacer) {
  if (!shows_output_order && CanOptimize(*op)) {
    return RewriteGet(std::move(op), replacer);
  }

  // Recurse into children
  const auto shows_input_order = ShowsInputOrder(*op, shows_output_order);
  for (auto& child : op->children) {
    child = RewritePlan(std::move(child), shows_input_order, replacer);
  }
  return op;
}

}  // namespace duckdb
