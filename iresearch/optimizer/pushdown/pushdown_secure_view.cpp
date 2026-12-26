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
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/expression_barrier.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/planner/operator/logical_set_operation.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

using ColumnDefinitions =
  irs::containers::FlatHashMap<TableIndex,
                               std::reference_wrapper<LogicalOperator>>;

static void CollectColumnDefinitions(LogicalOperator& op,
                                     ColumnDefinitions& definitions) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
      definitions.emplace(downCast<LogicalProjection>(op).table_index, op);
      break;
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      definitions.emplace(downCast<LogicalAggregate>(op).group_index, op);
      break;
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
      definitions.emplace(downCast<LogicalSetOperation>(op).table_index, op);
      break;
    default:
      break;
  }
  for (auto& child : op.children) {
    CollectColumnDefinitions(*child, definitions);
  }
}

static bool IsLeakproofInView(const Expression& expr,
                              const ColumnDefinitions& definitions);

static bool IsLeakproofColumn(ColumnBinding binding,
                              const ColumnDefinitions& definitions) {
  auto entry = definitions.find(binding.table_index);
  if (entry == definitions.end()) {
    return true;
  }
  auto& op = entry->second.get();
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return IsLeakproofInView(
        downCast<LogicalProjection>(op).GetExpression(binding), definitions);
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return IsLeakproofInView(
        downCast<LogicalAggregate>(op).GetExpression(binding), definitions);
    default:
      for (auto& child : op.children) {
        if (!IsLeakproofColumn(child->GetColumnBindings()[binding.column_index],
                               definitions)) {
          return false;
        }
      }
      return true;
  }
}

static bool IsLeakproofInView(const Expression& expr,
                              const ColumnDefinitions& definitions) {
  bool leakproof = ExpressionBarrier::IsLeakproof(expr);
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      leakproof = leakproof && IsLeakproofColumn(column.Binding(), definitions);
    });
  return leakproof;
}

static bool RetainSecureViewFilter(std::unique_ptr<Expression>& expression,
                                   const LogicalSecureView& view) {
  if (expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& column = downCast<BoundColumnRefExpression>(*expression);
    if (column.Depth() != 0 ||
        view.output_bindings.size() != view.output_expressions.size()) {
      return false;
    }
    for (idx_t i = 0; i < view.output_bindings.size(); i++) {
      if (column.Binding() == view.output_bindings[i]) {
        expression = view.output_expressions[i]->Copy();
        return true;
      }
    }
    return false;
  }
  bool valid = true;
  ExpressionIterator::EnumerateChildren(
    *expression, [&](std::unique_ptr<Expression>& child) {
      valid = RetainSecureViewFilter(child, view) && valid;
    });
  return valid;
}

static void RejectIndexConditions(LogicalOperator& op) {
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [](std::unique_ptr<Expression>* expr) {
      ExpressionBarrier::RejectIndexCondition(**expr);
    });
  for (auto& child : op.children) {
    RejectIndexConditions(*child);
  }
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownSecureView(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_SECURE_VIEW);
  // filters can be pushed into a secure view, but only if evaluating them on
  // rows that the view does not emit cannot be observed from the outside.
  // Expressions that can throw an error or have side effects are wrapped in a
  // barrier: those are never pushed past an operator inside the view that
  // removes rows, and are always evaluated after the filters they end up next
  // to.
  auto& secure_view = downCast<LogicalSecureView>(*op);
  if (!filters.empty() && !secure_view.propagate_statistics &&
      !op->has_estimated_cardinality) {
    op->SetEstimatedCardinality(
      op->children[0]->EstimateCardinality(optimizer.context));
  }
  FilterPushdown child_pushdown(optimizer, convert_mark_joins, projection_mode);
  bool index_conditions = false;
  ColumnDefinitions definitions;
  if (!filters.empty()) {
    CollectColumnDefinitions(*op->children[0], definitions);
  }
  for (auto& f : filters) {
    auto expr = std::move(f->filter);
    if (secure_view.has_source) {
      auto source_filter = expr->Copy();
      if (!RetainSecureViewFilter(source_filter, secure_view)) {
        source_filter.reset();
      }
      secure_view.source_filters.push_back(std::move(source_filter));
    }
    // the operators inside the view are never shown - report the filter as part
    // of the boundary node instead
    secure_view.pushed_filters.push_back(expr->ToString());
    if (ExpressionBarrier::IsIndexCondition(*expr)) {
      index_conditions = true;
    } else if ((ExpressionBarrier::Required(*expr) ||
                !IsLeakproofInView(*expr, definitions)) &&
               !ExpressionBarrier::Contains(*expr)) {
      const bool answered = ExpressionBarrier::AnsweredByIndex(*expr);
      if (answered && !expr->HasParameter()) {
        index_conditions = true;
        expr = ExpressionBarrier::WrapIndexCondition(std::move(expr));
      } else {
        if (answered) {
          optimizer.binder.SetAlwaysRequireRebind();
        }
        expr = ExpressionBarrier::Wrap(std::move(expr));
      }
    }
    expr->SetRewriteGuard(RewriteGuard::DERIVED);
    if (child_pushdown.AddFilter(std::move(expr)) ==
        FilterResult::UNSATISFIABLE) {
      // filter statically evaluates to false, strip tree
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
  }
  filters.clear();
  child_pushdown.GenerateFilters();

  // note that the boundary node is always kept in place, even if the child
  // collapses into an empty result - the plan outside the view must not depend
  // on anything the optimizer learns about the contents of the view
  op->children[0] = child_pushdown.Rewrite(std::move(op->children[0]));
  if (index_conditions) {
    RejectIndexConditions(*op->children[0]);
  }
  return op;
}

}  // namespace duckdb
