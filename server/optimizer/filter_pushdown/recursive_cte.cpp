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

#include "server/planner/operator/recursive_cte.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/repeatability.hpp"
#include "server/planner/operator/set_operation.hpp"

namespace duckdb {
namespace {

struct ForwardedColumns {
  TableIndex cte_index;
  column_binding_map_t<ProjectionIndex> columns;
};

bool JoinOutputsInput(const LogicalJoin& join, idx_t child) {
  switch (join.join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::LEFT:
      return child == 0;
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
    case JoinType::RIGHT:
      return child == 1;
    default:
      return true;
  }
}

bool FindForwardedColumns(LogicalOperator& op, ForwardedColumns& result) {
  if (ClassifyLogicalOperatorRepeatability(op) !=
      LogicalOperatorRepeatability::REPEATABLE) {
    return false;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      auto& ref = downCast<LogicalCTERef>(op);
      if (ref.is_recurring || ref.correlated_columns != 0) {
        return false;
      }
      result.cte_index = ref.cte_index;
      for (auto& binding : ref.GetColumnBindings()) {
        result.columns.emplace(binding, binding.column_index);
      }
      return true;
    }
    case LogicalOperatorType::LOGICAL_GET:
      return op.children.empty() &&
             !downCast<LogicalGet>(op).extra_info.sample_options;
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return FindForwardedColumns(*op.children[0], result);
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(op);
      if (!FindForwardedColumns(*projection.children[0], result)) {
        return false;
      }
      column_binding_map_t<ProjectionIndex> projected;
      for (auto expr_idx :
           ProjectionIndex::GetIndexes(projection.expressions.size())) {
        auto& expr = *projection.expressions[expr_idx];
        if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
          continue;
        }
        auto entry = result.columns.find(
          downCast<BoundColumnRefExpression>(expr).Binding());
        if (entry != result.columns.end()) {
          projected.emplace(ColumnBinding(projection.table_index, expr_idx),
                            entry->second);
        }
      }
      result.columns = std::move(projected);
      return true;
    }
    case LogicalOperatorType::LOGICAL_UNION: {
      auto& setop = downCast<LogicalSetOperation>(op);
      for (idx_t child_idx = 0; child_idx < op.children.size(); child_idx++) {
        ForwardedColumns child;
        if (!FindForwardedColumns(*op.children[child_idx], child) ||
            !child.cte_index.IsValid() ||
            (child_idx > 0 && child.cte_index != result.cte_index)) {
          return false;
        }
        const auto child_bindings = op.children[child_idx]->GetColumnBindings();
        column_binding_map_t<ProjectionIndex> forwarded;
        for (auto column : ProjectionIndex::GetIndexes(setop.column_count)) {
          const ColumnBinding output(setop.table_index, column);
          auto entry = child.columns.find(child_bindings[column]);
          if (entry == child.columns.end()) {
            continue;
          }
          auto previous = result.columns.find(output);
          if (child_idx == 0 || (previous != result.columns.end() &&
                                 previous->second == entry->second)) {
            forwarded.emplace(output, entry->second);
          }
        }
        result.cte_index = child.cte_index;
        result.columns = std::move(forwarded);
      }
      return true;
    }
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      auto& cte = downCast<LogicalMaterializedCTE>(op);
      ForwardedColumns producer;
      if (!FindForwardedColumns(*cte.children[1], result) ||
          result.cte_index != cte.table_index ||
          !FindForwardedColumns(*cte.children[0], producer)) {
        return false;
      }
      auto outputs = cte.children[0]->GetColumnBindings();
      column_binding_map_t<ProjectionIndex> forwarded;
      for (auto& [binding, position] : result.columns) {
        auto entry = producer.columns.find(outputs[position]);
        if (entry != producer.columns.end()) {
          forwarded.emplace(binding, entry->second);
        }
      }
      result.cte_index = producer.cte_index;
      result.columns = std::move(forwarded);
      return true;
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      switch (downCast<LogicalJoin>(op).join_type) {
        case JoinType::INNER:
        case JoinType::LEFT:
        case JoinType::RIGHT:
        case JoinType::SEMI:
        case JoinType::ANTI:
        case JoinType::RIGHT_SEMI:
        case JoinType::RIGHT_ANTI:
          break;
        default:
          return false;
      }
      break;
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      break;
    default:
      return false;
  }
  for (idx_t i = 0; i < op.children.size(); i++) {
    ForwardedColumns child;
    if (!FindForwardedColumns(*op.children[i], child)) {
      return false;
    }
    if (!child.cte_index.IsValid()) {
      continue;
    }
    if (result.cte_index.IsValid() ||
        (op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT &&
         !JoinOutputsInput(downCast<LogicalJoin>(op), i))) {
      return false;
    }
    result = std::move(child);
  }
  return true;
}

}  // namespace

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownRecursiveCTE(
  std::unique_ptr<LogicalOperator> op) {
  auto& cte = downCast<LogicalRecursiveCTE>(*op);
  if (filters.empty() || cte.ref_recurring || !cte.key_targets.empty() ||
      !cte.payload_aggregates.empty() || !cte.correlated_columns.empty() ||
      absl::c_any_of(filters, [](const std::unique_ptr<Filter>& filter) {
        return filter->filter->IsVolatile();
      })) {
    return FinishPushdown(std::move(op));
  }
  ForwardedColumns forwarded;
  auto& step = *cte.children[1];
  if (!FindForwardedColumns(step, forwarded) ||
      forwarded.cte_index != cte.table_index ||
      !LogicalSubtreeIsRepeatable(*cte.children[0]) ||
      HasExternalCTEReferences(*cte.children[0])) {
    return FinishPushdown(std::move(op));
  }
  const auto rewrite_child = [&](idx_t child_idx) {
    FilterPushdown pushdown(optimizer, options);
    cte.children[child_idx] =
      pushdown.Rewrite(std::move(cte.children[child_idx]));
  };
  rewrite_child(0);
  const auto step_bindings = step.GetColumnBindings();
  const auto seed_bindings = cte.children[0]->GetColumnBindings();
  BindingReplacementGraph seed_columns;
  for (auto column : ProjectionIndex::GetIndexes(step_bindings.size())) {
    auto entry = forwarded.columns.find(step_bindings[column]);
    if (entry != forwarded.columns.end() && entry->second == column) {
      seed_columns.Add(ColumnBinding(cte.table_index, column),
                       seed_bindings[column]);
    }
  }
  ColumnBindingReplacer replacer;
  seed_columns.AddTo(replacer);
  auto seed_options = options;
  seed_options.projection_mode = ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS;
  FilterPushdown seed_pushdown(optimizer, seed_options);
  if (cte.types.empty()) {
    cte.ResolveOperatorTypes();
  }
  std::vector<std::unique_ptr<Filter>> remaining;
  for (auto& filter : filters) {
    auto& expr = *filter->filter;
    bool can_push = !filter->bindings.empty() && !filter->has_barrier &&
                    !expr.CanThrow() &&
                    !ExpressionFilter::IsOptionalExpression(expr) &&
                    (cte.union_all ||
                     AgreesOnEqualValues(optimizer.context, expr, cte.types));
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      expr, [&](const BoundColumnRefExpression& colref) {
        can_push = can_push && seed_columns.Find(colref.Binding());
      });
    if (!can_push) {
      remaining.push_back(std::move(filter));
      continue;
    }
    replacer.VisitExpression(&filter->filter);
    filter->ExtractBindings();
    seed_pushdown.filters.push_back(std::move(filter));
  }
  filters = std::move(remaining);
  if (!seed_pushdown.filters.empty()) {
    cte.children[0] = seed_pushdown.Rewrite(std::move(cte.children[0]));
  }
  rewrite_child(1);
  return PushFinalFilters(std::move(op));
}

}  // namespace duckdb
