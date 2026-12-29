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

#include "server/planner/subquery/dependent_join_cte_rewriter.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <functional>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/type.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/subquery_value.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression_nullability.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/dependent_join.hpp"
#include "server/planner/operator/list.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/subquery/equal_outer_values.hpp"
#include "server/planner/unique_keys.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

static constexpr const char* DOMAIN_ELIMINATION_PROFILER_KEY =
  "optimizer.domain_elimination";

static std::vector<Identifier> GenerateCTEColumnNames(idx_t column_count,
                                                      std::string_view prefix) {
  std::vector<Identifier> result;
  result.reserve(column_count);
  for (idx_t i = 0; i < column_count; i++) {
    result.emplace_back(absl::StrCat(prefix, i));
  }
  return result;
}

static BindingReplacementGraph CreateConstructedBindingReplacements(
  const std::vector<ColumnBinding>& old_bindings,
  const std::vector<ColumnBinding>& new_bindings) {
  D_ASSERT(old_bindings.size() == new_bindings.size());
  BindingReplacementGraph result;
  for (idx_t i = 0; i < old_bindings.size(); i++) {
    if (old_bindings[i] != new_bindings[i]) {
      result.Add(old_bindings[i], new_bindings[i]);
    }
  }
  return result;
}

static idx_t CountCTERefs(const LogicalOperator& op, TableIndex cte_index) {
  idx_t count = op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
                downCast<LogicalCTERef>(op).cte_index == cte_index;
  for (auto& child : op.children) {
    count += CountCTERefs(*child, cte_index);
  }
  return count;
}

static optional_idx FindBindingIndex(const std::vector<ColumnBinding>& bindings,
                                     const ColumnBinding& binding) {
  auto entry = absl::c_find(bindings, binding);
  if (entry == bindings.end()) {
    return optional_idx();
  }
  return NumericCast<idx_t>(entry - bindings.begin());
}

static bool GetBoundColumnRefBinding(const Expression& expr,
                                     ColumnBinding& binding) {
  if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  auto& colref = downCast<BoundColumnRefExpression>(expr);
  if (colref.Depth() != 0) {
    return false;
  }
  binding = colref.Binding();
  return true;
}

static void AddFilterToOperator(std::unique_ptr<LogicalOperator>& child,
                                std::unique_ptr<Expression> filter) {
  if (child->type == LogicalOperatorType::LOGICAL_FILTER &&
      !child->HasProjectionMap()) {
    downCast<LogicalFilter>(*child).expressions.push_back(std::move(filter));
    return;
  }

  auto new_filter = std::make_unique<LogicalFilter>();
  new_filter->expressions.push_back(std::move(filter));
  new_filter->children.push_back(std::move(child));
  child = std::move(new_filter);
}

static bool GetExpressionColumnBindings(Expression& expr,
                                        column_binding_set_t& bindings) {
  bool depth_zero = true;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      if (colref.Depth() == 0) {
        bindings.insert(colref.Binding());
      } else {
        depth_zero = false;
      }
    });
  return depth_zero;
}

static bool ChildContainsBindings(LogicalOperator& child,
                                  const column_binding_set_t& bindings) {
  column_binding_set_t child_bindings;
  for (auto& binding : child.GetColumnBindings()) {
    child_bindings.insert(binding);
  }
  for (auto& binding : bindings) {
    if (child_bindings.find(binding) == child_bindings.end()) {
      return false;
    }
  }
  return true;
}

static bool FilterReferencesJoinInput(LogicalDependentJoin& join,
                                      Expression& filter) {
  column_binding_set_t filter_bindings;
  if (!GetExpressionColumnBindings(filter, filter_bindings)) {
    return false;
  }
  if (filter_bindings.empty()) {
    return false;
  }
  return ChildContainsBindings(*join.children[0], filter_bindings);
}

static bool ExpressionReferencesChild(Expression& expr,
                                      LogicalOperator& child) {
  column_binding_set_t expr_bindings;
  if (!GetExpressionColumnBindings(expr, expr_bindings)) {
    return false;
  }
  if (expr_bindings.empty()) {
    return false;
  }
  column_binding_set_t child_bindings;
  for (auto& binding : child.GetColumnBindings()) {
    child_bindings.insert(binding);
  }
  for (auto& binding : expr_bindings) {
    if (child_bindings.find(binding) != child_bindings.end()) {
      return true;
    }
  }
  return false;
}

static NullRejection ExpressionNullRejectsRHS(Expression& expr,
                                              LogicalDependentJoin& join) {
  auto& rhs = *join.children[1];
  if (!ExpressionReferencesChild(expr, rhs)) {
    return NullRejection::NONE;
  }
  const bool is_comparison = BoundComparisonExpression::IsComparison(expr);
  if (!is_comparison &&
      expr.GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
    return NullRejection::NONE;
  }
  const auto rhs_output = rhs.GetColumnBindings();
  const auto becomes_null = [&](const Expression& operand) {
    return ExpressionBecomesNull(
      operand, [&](const BoundColumnRefExpression& column) {
        return column.Depth() == 0 &&
               absl::c_linear_search(rhs_output, column.Binding());
      });
  };
  if (is_comparison) {
    return becomes_null(expr) ? NullRejection::COMPARISON : NullRejection::NONE;
  }
  return ExpressionIterator::AnyChild(expr, becomes_null)
           ? NullRejection::NULL_TEST
           : NullRejection::NONE;
}

static NullRejection FilterNullRejectsRHS(LogicalFilter& filter,
                                          LogicalDependentJoin& join) {
  auto result = NullRejection::NONE;
  if (filter.HasProjectionMap() || join.join_type != JoinType::SINGLE) {
    return result;
  }
  for (auto& expr : filter.expressions) {
    result = std::max(result, ExpressionNullRejectsRHS(*expr, join));
  }
  return result;
}

static bool ExpressionIsMarkerRef(Expression& expr, TableIndex mark_index) {
  if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  auto& colref = downCast<BoundColumnRefExpression>(expr);
  return colref.Depth() == 0 && colref.Binding().table_index == mark_index;
}

static bool IsMarkJoin(const LogicalOperator& op) {
  return (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN ||
          op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) &&
         downCast<LogicalComparisonJoin>(op).join_type == JoinType::MARK;
}

static void CountMarkerReads(
  LogicalOperator& op, irs::containers::FlatHashMap<TableIndex, idx_t>& reads) {
  for (auto& child : op.children) {
    CountMarkerReads(*child, reads);
  }
  if (IsMarkJoin(op)) {
    reads.emplace(downCast<LogicalComparisonJoin>(op).mark_index, 0);
  }
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expr) {
      ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
        **expr, [&](const BoundColumnRefExpression& colref) {
          if (auto entry = reads.find(colref.Binding().table_index);
              entry != reads.end()) {
            entry->second++;
          }
        });
    });
}

static bool FilterNegatesMarker(LogicalFilter& filter,
                                LogicalComparisonJoin& join) {
  if (filter.HasProjectionMap() || join.join_type != JoinType::MARK) {
    return false;
  }
  for (auto& expr : filter.expressions) {
    if (expr->GetExpressionType() != ExpressionType::OPERATOR_NOT) {
      continue;
    }
    auto& op = downCast<BoundOperatorExpression>(*expr);
    if (!op.GetChildren().empty() &&
        ExpressionIsMarkerRef(*op.GetChildren()[0], join.mark_index)) {
      return true;
    }
  }
  return false;
}

static void CollectMarkerIndexes(LogicalOperator& op,
                                 std::set<TableIndex>& marker_indexes) {
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    if (join.join_type == JoinType::MARK) {
      marker_indexes.insert(join.mark_index);
    }
  }
  for (auto& child : op.children) {
    CollectMarkerIndexes(*child, marker_indexes);
  }
}

struct MarkerBindingInfo {
  std::set<TableIndex> marker_indexes;
  bool simple = false;
};

using marker_binding_map_t = column_binding_map_t<MarkerBindingInfo>;

static void CollectExpressionMarkerReferences(
  Expression& expr, const std::set<TableIndex>& marker_indexes,
  std::set<TableIndex>& referenced_markers) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      if (colref.Depth() == 0 &&
          marker_indexes.find(colref.Binding().table_index) !=
            marker_indexes.end()) {
        referenced_markers.insert(colref.Binding().table_index);
      }
    });
}

static marker_binding_map_t CreateMarkerBindingMap(
  const std::set<TableIndex>& marker_indexes) {
  marker_binding_map_t result;
  for (auto marker_index : marker_indexes) {
    MarkerBindingInfo info;
    info.marker_indexes.insert(marker_index);
    info.simple = true;
    result.emplace(ColumnBinding(marker_index, ProjectionIndex(0)),
                   std::move(info));
  }
  return result;
}

static void CollectExpressionMarkerReferences(
  Expression& expr, const marker_binding_map_t& marker_bindings,
  std::set<TableIndex>& referenced_markers) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      if (colref.Depth() != 0) {
        return;
      }
      auto entry = marker_bindings.find(colref.Binding());
      if (entry == marker_bindings.end()) {
        return;
      }
      referenced_markers.insert(entry->second.marker_indexes.begin(),
                                entry->second.marker_indexes.end());
    });
}

static bool ExpressionIsSimpleMarkerBinding(
  Expression& expr, const marker_binding_map_t& marker_bindings) {
  if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  auto& colref = downCast<BoundColumnRefExpression>(expr);
  if (colref.Depth() != 0) {
    return false;
  }
  auto entry = marker_bindings.find(colref.Binding());
  return entry != marker_bindings.end() && entry->second.simple;
}

static bool ExpressionIsSimpleMarkerReference(
  Expression& expr, const marker_binding_map_t& marker_bindings) {
  if (ExpressionIsSimpleMarkerBinding(expr, marker_bindings)) {
    return true;
  }
  if (expr.GetExpressionType() != ExpressionType::OPERATOR_NOT) {
    return false;
  }
  auto& not_expr = downCast<BoundOperatorExpression>(expr);
  return not_expr.GetChildren().size() == 1 &&
         ExpressionIsSimpleMarkerBinding(*not_expr.GetChildren()[0],
                                         marker_bindings);
}

static MarkerBindingInfo GetMarkerBindingInfo(
  Expression& expr, const marker_binding_map_t& marker_bindings) {
  MarkerBindingInfo result;
  CollectExpressionMarkerReferences(expr, marker_bindings,
                                    result.marker_indexes);
  result.simple = !result.marker_indexes.empty() &&
                  ExpressionIsSimpleMarkerReference(expr, marker_bindings);
  return result;
}

static void AddProjectionMarkerBindings(LogicalProjection& projection,
                                        marker_binding_map_t& marker_bindings) {
  auto projection_bindings = projection.GetColumnBindings();
  D_ASSERT(projection_bindings.size() == projection.expressions.size());
  for (idx_t expr_idx = 0; expr_idx < projection.expressions.size();
       expr_idx++) {
    auto info =
      GetMarkerBindingInfo(*projection.expressions[expr_idx], marker_bindings);
    if (info.marker_indexes.empty()) {
      continue;
    }
    marker_bindings.emplace(projection_bindings[expr_idx], std::move(info));
  }
}

static void CollectMarkerReferences(
  LogicalOperator& op, marker_binding_map_t& marker_bindings,
  std::set<TableIndex>& preserve_marker_indexes,
  std::set<TableIndex>& simple_marker_indexes) {
  for (auto& child : op.children) {
    CollectMarkerReferences(*child, marker_bindings, preserve_marker_indexes,
                            simple_marker_indexes);
  }
  std::vector<std::reference_wrapper<Expression>> expressions;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expr) {
      expressions.emplace_back(**expr);
    });
  std::set<TableIndex> simple_filter_markers;
  bool has_complex_marker_reference = false;
  for (auto& expr : expressions) {
    auto info = GetMarkerBindingInfo(expr.get(), marker_bindings);
    if (info.marker_indexes.empty()) {
      continue;
    }
    if (!info.simple) {
      preserve_marker_indexes.insert(info.marker_indexes.begin(),
                                     info.marker_indexes.end());
      has_complex_marker_reference = true;
    } else if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
      simple_filter_markers.insert(info.marker_indexes.begin(),
                                   info.marker_indexes.end());
    } else {
      simple_marker_indexes.insert(info.marker_indexes.begin(),
                                   info.marker_indexes.end());
    }
  }
  if (has_complex_marker_reference) {
    simple_marker_indexes.insert(simple_filter_markers.begin(),
                                 simple_filter_markers.end());
  }
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    AddProjectionMarkerBindings(downCast<LogicalProjection>(op),
                                marker_bindings);
  }
}

static bool RewriteFilterThroughProjections(
  std::unique_ptr<Expression>& expr,
  const std::vector<std::reference_wrapper<LogicalProjection>>& projections) {
  for (auto& projection : projections) {
    bool can_push = true;
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      expr,
      [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>&) {
        ColumnBinding input;
        can_push = can_push && colref.Depth() == 0 &&
                   GetBoundColumnRefBinding(
                     projection.get().GetExpression(colref.Binding()), input);
        if (can_push) {
          colref.BindingMutable() = input;
        }
      });
    if (!can_push) {
      return false;
    }
  }
  return true;
}

static bool PushFilterIntoDependentJoinInput(
  std::unique_ptr<LogicalOperator>& plan) {
  auto& filter = downCast<LogicalFilter>(*plan);
  if (filter.HasProjectionMap()) {
    return false;
  }
  std::reference_wrapper<LogicalOperator> input = *filter.children[0];
  std::vector<std::reference_wrapper<LogicalProjection>> projections;
  while (input.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(input.get());
    projections.push_back(projection);
    input = *projection.children[0];
  }
  if (input.get().type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    return false;
  }

  bool changed = false;
  auto& join = downCast<LogicalDependentJoin>(input.get());
  if (!projections.empty() && join.join_type != JoinType::INNER &&
      join.join_type != JoinType::LEFT) {
    return false;
  }
  for (auto& projection : projections) {
    for (auto& expr : projection.get().expressions) {
      if (ExpressionBarrier::Required(*expr) ||
          ExpressionBarrier::Contains(*expr)) {
        return false;
      }
    }
  }
  std::vector<std::unique_ptr<Expression>> remaining_expressions;
  auto expressions = std::move(filter.expressions);
  LogicalFilter::SplitPredicates(expressions);
  for (auto& expr : expressions) {
    if (!projections.empty()) {
      if (!ExpressionBarrier::Required(*expr) &&
          !ExpressionBarrier::Contains(*expr)) {
        auto rewritten = expr->Copy();
        if (RewriteFilterThroughProjections(rewritten, projections) &&
            FilterReferencesJoinInput(join, *rewritten)) {
          AddFilterToOperator(join.children[0], std::move(rewritten));
          changed = true;
          continue;
        }
      }
      remaining_expressions.push_back(std::move(expr));
      continue;
    }
    if (FilterReferencesJoinInput(join, *expr)) {
      AddFilterToOperator(join.children[0], std::move(expr));
      changed = true;
      continue;
    }
    remaining_expressions.push_back(std::move(expr));
  }

  if (remaining_expressions.empty()) {
    plan = std::move(filter.children[0]);
  } else {
    filter.expressions = std::move(remaining_expressions);
  }
  return changed;
}

static bool IsPlainInnerJoin(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
         (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
          downCast<LogicalComparisonJoin>(op).join_type == JoinType::INNER &&
          !op.HasProjectionMap());
}

static bool PushFiltersIntoDependentJoinInputs(
  std::unique_ptr<LogicalOperator>& plan) {
  bool changed = false;
  for (auto& child : plan->children) {
    changed = PushFiltersIntoDependentJoinInputs(child) || changed;
  }
  if (plan->type == LogicalOperatorType::LOGICAL_FILTER) {
    changed = PushFilterIntoDependentJoinInput(plan) || changed;
  }
  return changed;
}

static bool IsColumnEqualityPredicate(Expression& expr) {
  if (!BoundComparisonExpression::IsComparison(expr)) {
    return false;
  }
  switch (expr.GetExpressionType()) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      break;
    default:
      return false;
  }
  auto& comparison = downCast<BoundFunctionExpression>(expr);
  auto& lhs = BoundComparisonExpression::Left(comparison);
  auto& rhs = BoundComparisonExpression::Right(comparison);
  if (lhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      rhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  return downCast<BoundColumnRefExpression>(lhs).Depth() == 0 &&
         downCast<BoundColumnRefExpression>(rhs).Depth() == 0;
}

static bool IsNonSelectiveJoinPredicate(Expression& expr) {
  if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    bool all_children_non_selective = true;
    ExpressionIterator::EnumerateChildren(expr, [&](Expression& child) {
      all_children_non_selective &= IsNonSelectiveJoinPredicate(child);
    });
    return all_children_non_selective;
  }
  return IsColumnEqualityPredicate(expr);
}

static bool IsSubqueryEvidenceSide(const LogicalOperator& op, idx_t child_idx) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      op.type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  switch (join.join_type) {
    case JoinType::MARK:
    case JoinType::SEMI:
    case JoinType::ANTI:
      return child_idx == 1;
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      return child_idx == 0;
    default:
      return false;
  }
}

static void ReplaceExpressionBindings(
  std::unique_ptr<Expression>& expr, const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions);

static std::vector<std::unique_ptr<Expression>> TraceCorrelatedColumnsIntoChild(
  const LogicalOperator& op, idx_t child_idx,
  const std::vector<std::unique_ptr<Expression>>& correlated_columns) {
  std::vector<std::unique_ptr<Expression>> result;
  result.reserve(correlated_columns.size());
  for (auto& column : correlated_columns) {
    result.push_back(column->Copy());
  }
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && child_idx == 0) {
    auto& projection = downCast<LogicalProjection>(op);
    auto projection_bindings = LogicalOperator::GenerateColumnBindings(
      projection.table_index, projection.expressions.size());
    for (auto& column : result) {
      ReplaceExpressionBindings(column, projection_bindings,
                                projection.expressions);
    }
  } else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
             child_idx == 0) {
    auto& aggregate = downCast<LogicalAggregate>(op);
    auto group_bindings = LogicalOperator::GenerateColumnBindings(
      aggregate.group_index, aggregate.groups.size());
    for (auto& column : result) {
      ReplaceExpressionBindings(column, group_bindings, aggregate.groups);
    }
  }
  return result;
}

static bool CorrelatedColumnsReferenceOnlyChild(
  const std::vector<std::unique_ptr<Expression>>& correlated_columns,
  LogicalOperator& child) {
  if (correlated_columns.empty()) {
    return false;
  }
  for (auto& column : correlated_columns) {
    column_binding_set_t bindings;
    if (!GetExpressionColumnBindings(*column, bindings) || bindings.empty() ||
        !ChildContainsBindings(child, bindings)) {
      return false;
    }
  }
  return true;
}

static bool IsUnrelatedNullableJoinSide(
  const LogicalOperator& op, idx_t child_idx,
  const std::vector<std::unique_ptr<Expression>>& correlated_columns) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      op.type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  if ((join.join_type == JoinType::LEFT ||
       join.join_type == JoinType::SINGLE) &&
      child_idx == 1) {
    return CorrelatedColumnsReferenceOnlyChild(correlated_columns,
                                               *op.children[0]);
  }
  if (join.join_type == JoinType::RIGHT && child_idx == 0) {
    return CorrelatedColumnsReferenceOnlyChild(correlated_columns,
                                               *op.children[1]);
  }
  return false;
}

static bool HasScanSelection(const LogicalGet& get) {
  for (const auto& entry : get.table_filters) {
    auto& expr =
      *ExpressionFilter::GetExpressionFilter(entry.Filter(), "HasScanSelection")
         .expr;
    if (expr.GetExpressionClass() != ExpressionClass::BOUND_OPERATOR ||
        expr.GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
      return true;
    }
  }
  return false;
}

static bool FiltersByMark(const LogicalOperator& op) {
  auto& join = downCast<LogicalComparisonJoin>(op);
  return (join.join_type == JoinType::SEMI ||
          join.join_type == JoinType::ANTI) &&
         join.mark_index.IsValid();
}

static void FindJoinsThatSelectRows(LogicalOperator& op) {
  StackDepth::Check();
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      FiltersByMark(op)) {
    downCast<LogicalComparisonJoin>(op).selects_outer_rows = true;
  }
  const auto bindings = op.GetColumnBindings();
  const column_binding_set_t columns(bindings.begin(), bindings.end());
  for (auto& child : op.children) {
    if (absl::c_any_of(child->GetColumnBindings(),
                       [&](const ColumnBinding& column) {
                         return columns.contains(column);
                       })) {
      FindJoinsThatSelectRows(*child);
    }
  }
}

using cte_definitions_t =
  irs::containers::FlatHashMap<TableIndex, const LogicalOperator*>;

static void CollectDefinitions(const LogicalOperator& op,
                               cte_definitions_t& definitions) {
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    definitions.emplace(downCast<LogicalMaterializedCTE>(op).table_index,
                        op.children[0].get());
  }
  for (auto& child : op.children) {
    CollectDefinitions(*child, definitions);
  }
}

static void CollectReadCTEs(const LogicalOperator& op,
                            const cte_definitions_t& definitions,
                            irs::containers::FlatHashSet<TableIndex>& ctes) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    const auto cte_index = downCast<LogicalCTERef>(op).cte_index;
    const auto definition = definitions.find(cte_index);
    if (definition != definitions.end() && ctes.insert(cte_index).second) {
      CollectReadCTEs(*definition->second, definitions, ctes);
    }
  }
  for (auto& child : op.children) {
    CollectReadCTEs(*child, definitions, ctes);
  }
}

static void FindAnchors(
  const LogicalOperator& op,
  std::vector<std::reference_wrapper<const LogicalOperator>>& anchors) {
  if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    anchors.emplace_back(*op.children[0]);
  }
  for (auto& child : op.children) {
    FindAnchors(*child, anchors);
  }
}

static irs::containers::FlatHashSet<TableIndex> FindSeedCTEs(
  const LogicalOperator& root) {
  irs::containers::FlatHashSet<TableIndex> result;
  std::vector<std::reference_wrapper<const LogicalOperator>> anchors;
  FindAnchors(root, anchors);
  if (anchors.empty()) {
    return result;
  }
  cte_definitions_t definitions;
  CollectDefinitions(root, definitions);
  for (const LogicalOperator& anchor : anchors) {
    CollectReadCTEs(anchor, definitions, result);
  }
  return result;
}

static bool SeedsRecursion(
  const LogicalOperator& op,
  const irs::containers::FlatHashSet<TableIndex>& seed_ctes) {
  return op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE ||
         (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
          seed_ctes.contains(downCast<LogicalCTE>(op).table_index));
}

static bool LooksUpOuterRows(
  const LogicalOperator& op,
  const irs::containers::FlatHashSet<TableIndex>& outer_rows_ctes,
  const cte_definitions_t& definitions) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  if (join.join_type != JoinType::SEMI && join.join_type != JoinType::ANTI &&
      join.join_type != JoinType::MARK) {
    return false;
  }
  auto& rows = SourceOfRows(*join.children[0]);
  if (rows.type != LogicalOperatorType::LOGICAL_CTE_REF) {
    return false;
  }
  const auto cte_index = downCast<LogicalCTERef>(rows).cte_index;
  if (!outer_rows_ctes.contains(cte_index)) {
    return false;
  }
  irs::containers::FlatHashSet<TableIndex> read_ctes;
  CollectReadCTEs(*join.children[1], definitions, read_ctes);
  return read_ctes.contains(cte_index);
}

static void FindJoinsThatLookUpRows(
  LogicalOperator& op,
  const irs::containers::FlatHashSet<TableIndex>& outer_rows_ctes,
  const cte_definitions_t& definitions) {
  if (LooksUpOuterRows(op, outer_rows_ctes, definitions)) {
    downCast<LogicalComparisonJoin>(op).looks_up_outer_rows = true;
  }
  for (auto& child : op.children) {
    FindJoinsThatLookUpRows(*child, outer_rows_ctes, definitions);
  }
}

static bool NodeHasSelection(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
      return FiltersByMark(op);
    case LogicalOperatorType::LOGICAL_GET:
      return HasScanSelection(downCast<LogicalGet>(op));
    case LogicalOperatorType::LOGICAL_FILTER:
      return absl::c_any_of(downCast<LogicalFilter>(op).expressions,
                            [](const std::unique_ptr<Expression>& expr) {
                              return !IsNonSelectiveJoinPredicate(*expr);
                            });
    default:
      return false;
  }
}

static bool HasDomainSelection(
  const LogicalOperator& op, const std::set<TableIndex>& marker_indexes,
  bool ignore_marker_filters,
  const std::vector<std::unique_ptr<Expression>>& correlated_columns) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET: {
      if (HasScanSelection(downCast<LogicalGet>(op))) {
        return true;
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_FILTER: {
      auto& filter = downCast<LogicalFilter>(op);
      for (auto& expr : filter.expressions) {
        if (ignore_marker_filters) {
          std::set<TableIndex> referenced_markers;
          CollectExpressionMarkerReferences(*expr, marker_indexes,
                                            referenced_markers);
          if (!referenced_markers.empty()) {
            continue;
          }
        }
        if (!IsNonSelectiveJoinPredicate(*expr)) {
          return true;
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      if (FiltersByMark(op)) {
        return true;
      }
      break;
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
      if (!ignore_marker_filters && FiltersByMark(op)) {
        return true;
      }
      break;
    default:
      break;
  }
  for (idx_t child_idx = 0; child_idx < op.children.size(); child_idx++) {
    if (IsSubqueryEvidenceSide(op, child_idx) ||
        IsUnrelatedNullableJoinSide(op, child_idx, correlated_columns)) {
      continue;
    }
    auto child_correlated_columns =
      TraceCorrelatedColumnsIntoChild(op, child_idx, correlated_columns);
    if (HasDomainSelection(*op.children[child_idx], marker_indexes,
                           ignore_marker_filters, child_correlated_columns)) {
      return true;
    }
  }
  return false;
}

static bool IsEvidenceSide(LogicalOperator& op, idx_t child_idx) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  switch (join.join_type) {
    case JoinType::MARK:
    case JoinType::ANTI:
      return child_idx == 1;
    case JoinType::RIGHT_ANTI:
      return child_idx == 0;
    default:
      return false;
  }
}

static bool HasEvidenceSide(JoinType join_type) {
  switch (join_type) {
    case JoinType::MARK:
    case JoinType::ANTI:
    case JoinType::RIGHT_ANTI:
      return true;
    default:
      return false;
  }
}

static bool ContainsSubqueryJoin(
  const LogicalOperator& op,
  const irs::containers::FlatHashSet<const LogicalOperator*>&
    unique_scalar_joins) {
  if (unique_scalar_joins.contains(&op)) {
    return true;
  }
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
      op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    switch (join.join_type) {
      case JoinType::MARK:
      case JoinType::SEMI:
      case JoinType::ANTI:
      case JoinType::RIGHT_SEMI:
      case JoinType::RIGHT_ANTI:
      case JoinType::SINGLE:
        return true;
      default:
        break;
    }
  }
  return absl::c_any_of(op.children, [&](const auto& child) {
    return ContainsSubqueryJoin(*child, unique_scalar_joins);
  });
}

static bool NestedJoinUsesAdditionalCorrelation(
  const LogicalOperator& op,
  const std::vector<std::unique_ptr<Expression>>& correlated_columns,
  conditions_t values) {
  const auto is_correlated = [&](const Expression& column) {
    return absl::c_any_of(correlated_columns, [&](const auto& correlated) {
      return Expression::Equals(column, *correlated);
    });
  };
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& join = downCast<LogicalDependentJoin>(op);
    if (!absl::c_all_of(join.domain_columns, [&](const auto& column) {
          return is_correlated(*column);
        })) {
      return true;
    }
    if (join.reads_unkeyed_columns) {
      const auto outer = join.children[0]->GetColumnBindings();
      const auto subquery = join.children[1]->GetColumnBindings();
      for (const Expression& value : values) {
        bool reads_subquery = false;
        bool reads_other_column = false;
        ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
          value, [&](const BoundColumnRefExpression& column) {
            if (absl::c_linear_search(subquery, column.Binding())) {
              reads_subquery = true;
            } else if (!is_correlated(column) &&
                       absl::c_linear_search(outer, column.Binding())) {
              reads_other_column = true;
            }
          });
        if (reads_subquery && reads_other_column) {
          return true;
        }
      }
    }
  }
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      SubqueryValue::Visit(
        **expr, [&](const Expression& value) { values.emplace_back(value); });
    });
  for (idx_t child_idx = 0; child_idx < op.children.size(); child_idx++) {
    if (IsSubqueryEvidenceSide(op, child_idx) ||
        IsUnrelatedNullableJoinSide(op, child_idx, correlated_columns)) {
      continue;
    }
    auto child_correlated_columns =
      TraceCorrelatedColumnsIntoChild(op, child_idx, correlated_columns);
    if (NestedJoinUsesAdditionalCorrelation(*op.children[child_idx],
                                            child_correlated_columns, values)) {
      return true;
    }
  }
  return false;
}

struct GeneratedDomainRef {
  optional_ptr<LogicalCTERef> cte_ref;
  std::vector<ColumnBinding> source_bindings;
  std::vector<ColumnBinding> output_bindings;
  std::vector<std::unique_ptr<Expression>> output_expressions;
  std::vector<std::unique_ptr<Expression>> filters;
  bool has_projection = false;
  bool has_selection = false;
};

static bool HasSingleEqualityJoinCondition(const LogicalComparisonJoin& join) {
  if (join.conditions.size() != 1) {
    return false;
  }
  auto& condition = join.conditions[0];
  return condition.IsComparison() &&
         (condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
          condition.GetComparisonType() ==
            ExpressionType::COMPARE_NOT_DISTINCT_FROM);
}

static void CollectEligibleSimpleMarkerIndexes(
  LogicalOperator& op, const std::set<TableIndex>& simple_marker_indexes,
  std::set<TableIndex>& preserve_marker_indexes) {
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    if (join.join_type == JoinType::MARK &&
        simple_marker_indexes.find(join.mark_index) !=
          simple_marker_indexes.end() &&
        HasSingleEqualityJoinCondition(join)) {
      preserve_marker_indexes.insert(join.mark_index);
    }
  }
  for (auto& child : op.children) {
    CollectEligibleSimpleMarkerIndexes(*child, simple_marker_indexes,
                                       preserve_marker_indexes);
  }
}

static bool IsTautologicalNotDistinctComparison(const Expression& expr) {
  if (expr.GetExpressionType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
      !BoundComparisonExpression::IsComparison(expr)) {
    return false;
  }
  auto& comparison = downCast<BoundFunctionExpression>(expr);
  auto& lhs = BoundComparisonExpression::Left(comparison);
  auto& rhs = BoundComparisonExpression::Right(comparison);
  if (lhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      rhs.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  auto& lhs_colref = downCast<BoundColumnRefExpression>(lhs);
  auto& rhs_colref = downCast<BoundColumnRefExpression>(rhs);
  return lhs_colref.Depth() == rhs_colref.Depth() &&
         lhs_colref.Binding() == rhs_colref.Binding();
}

static bool FindAndReplaceBindings(
  std::vector<ColumnBinding>& traced_bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions,
  const std::vector<ColumnBinding>& current_bindings) {
  for (auto& binding : traced_bindings) {
    idx_t current_idx;
    for (current_idx = 0; current_idx < expressions.size(); current_idx++) {
      if (binding == current_bindings[current_idx]) {
        break;
      }
    }

    if (current_idx == expressions.size() ||
        expressions[current_idx]->GetExpressionType() !=
          ExpressionType::BOUND_COLUMN_REF) {
      return false;
    }

    auto& colref =
      downCast<BoundColumnRefExpression>(*expressions[current_idx]);
    binding = colref.Binding();
  }
  return true;
}

class ExpressionBindingReplacer : public LogicalOperatorVisitor {
 public:
  ExpressionBindingReplacer(
    const std::vector<ColumnBinding>& bindings,
    const std::vector<std::unique_ptr<Expression>>& expressions)
    : bindings(bindings), expressions(expressions) {
    D_ASSERT(bindings.size() == expressions.size());
  }

  ExpressionBindingReplacer(
    const std::vector<ColumnBinding>& bindings,
    const std::vector<std::unique_ptr<Expression>>& expressions,
    optional_ptr<LogicalOperator> stop_operator)
    : bindings(bindings),
      expressions(expressions),
      stop_operator(stop_operator) {
    D_ASSERT(bindings.size() == expressions.size());
  }

  void VisitOperator(LogicalOperator& op) override {
    if (stop_operator && stop_operator.get() == &op) {
      return;
    }
    VisitOperatorChildren(op);
    VisitOperatorExpressions(op);
  }

  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr,
    std::unique_ptr<Expression>* expr_ptr) override {
    if (expr.Depth() != 0) {
      return nullptr;
    }
    for (idx_t idx = 0; idx < bindings.size(); idx++) {
      if (expr.Binding() == bindings[idx]) {
        return expressions[idx]->Copy();
      }
    }
    return nullptr;
  }

 private:
  const std::vector<ColumnBinding>& bindings;
  const std::vector<std::unique_ptr<Expression>>& expressions;
  optional_ptr<LogicalOperator> stop_operator;
};

static void ReplaceExpressionBindings(
  std::unique_ptr<Expression>& expr, const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  if (bindings.empty()) {
    return;
  }
  ExpressionBindingReplacer replacer(bindings, expressions);
  replacer.VisitExpression(&expr);
}

static void MergeBindingExpressionReplacements(
  BindingReplacementGraph& replacements,
  const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  D_ASSERT(bindings.size() == expressions.size());
  for (idx_t i = 0; i < bindings.size(); i++) {
    ColumnBinding target;
    if (GetBoundColumnRefBinding(*expressions[i], target)) {
      replacements.Add(ReplacementBinding(bindings[i], target,
                                          expressions[i]->GetReturnType()));
    }
  }
}

static bool ExpressionReferencesBinding(
  const Expression& expr, const std::vector<ColumnBinding>& bindings) {
  bool found = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      if (colref.Depth() == 0 &&
          FindBindingIndex(bindings, colref.Binding()).IsValid()) {
        found = true;
      }
    });
  return found;
}

static bool CoversAllBindings(
  const std::vector<ColumnBinding>& all_bindings,
  const std::vector<ColumnBinding>& covered_bindings) {
  if (all_bindings.size() != covered_bindings.size()) {
    return false;
  }
  for (auto& binding : all_bindings) {
    idx_t match_count = 0;
    for (auto& covered_binding : covered_bindings) {
      if (binding == covered_binding) {
        match_count++;
      }
    }
    if (match_count != 1) {
      return false;
    }
  }
  return true;
}

static bool AddExpressionReplacement(
  std::vector<ColumnBinding>& bindings,
  std::vector<std::unique_ptr<Expression>>& expressions, ColumnBinding binding,
  std::unique_ptr<Expression> expression) {
  for (idx_t binding_idx = 0; binding_idx < bindings.size(); binding_idx++) {
    if (bindings[binding_idx] != binding) {
      continue;
    }
    return expressions[binding_idx]->Equals(*expression);
  }
  bindings.push_back(binding);
  expressions.push_back(std::move(expression));
  return true;
}

static void ReplaceOperatorBindings(
  LogicalOperator& op, const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions,
  optional_ptr<LogicalOperator> stop_operator) {
  if (bindings.empty()) {
    return;
  }
  ExpressionBindingReplacer replacer(bindings, expressions, stop_operator);
  replacer.VisitOperator(op);
}

static bool CapturesThrowingReplacement(
  const Expression& expr, const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  if (!ExpressionIterator::CapturesErrors(expr)) {
    return false;
  }
  bool captures = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      if (captures || colref.Depth() != 0) {
        return;
      }
      auto index = FindBindingIndex(bindings, colref.Binding());
      captures = index.IsValid() &&
                 SubqueryValue::CanThrow(*expressions[index.GetIndex()]);
    });
  return captures;
}

static bool CapturesThrowingReplacement(
  const LogicalOperator& op, const LogicalOperator& rewritten,
  const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  if (&op == &rewritten) {
    return false;
  }
  bool captures = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      captures =
        captures || CapturesThrowingReplacement(**expr, bindings, expressions);
    });
  return captures ||
         absl::c_any_of(op.children,
                        [&](const std::unique_ptr<LogicalOperator>& child) {
                          return CapturesThrowingReplacement(
                            *child, rewritten, bindings, expressions);
                        });
}

static bool RewriteCapturesErrors(
  const LogicalOperator& root, const LogicalOperator& rewritten,
  const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  return absl::c_any_of(expressions,
                        [](const std::unique_ptr<Expression>& expr) {
                          return expr->CanThrow();
                        }) &&
         CapturesThrowingReplacement(root, rewritten, bindings, expressions);
}

static std::unique_ptr<Expression> ComposeExpression(
  const Expression& expr, const std::vector<ColumnBinding>& bindings,
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  if (CapturesThrowingReplacement(expr, bindings, expressions)) {
    return nullptr;
  }
  auto result = expr.Copy();
  ReplaceExpressionBindings(result, bindings, expressions);
  return result;
}

enum class GeneratedDomainAction {
  REMOVE,
  PRESERVE,
};

static optional_idx FindDomainOutput(const Expression& expression,
                                     const GeneratedDomainRef& domain) {
  ColumnBinding binding;
  return GetBoundColumnRefBinding(expression, binding)
           ? FindBindingIndex(domain.output_bindings, binding)
           : optional_idx();
}

static bool ReferencesDomain(const Expression& expression,
                             const GeneratedDomainRef& domain) {
  return ExpressionReferencesBinding(expression, domain.output_bindings) ||
         ExpressionReferencesBinding(expression, domain.source_bindings);
}

static bool DoesNotObserveKeys(const Expression& expression,
                               const std::vector<ColumnBinding>& keys) {
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF: {
      auto& column = downCast<BoundColumnRefExpression>(expression);
      return column.Depth() == 0 &&
             !FindBindingIndex(keys, column.Binding()).IsValid();
    }
    case ExpressionClass::BOUND_LAMBDA:
    case ExpressionClass::BOUND_LAMBDA_REF:
    case ExpressionClass::BOUND_SUBQUERY:
    case ExpressionClass::BOUND_REF:
      return false;
    default:
      break;
  }
  bool safe = true;
  ExpressionIterator::EnumerateChildren(
    expression,
    [&](const Expression& child) { safe &= DoesNotObserveKeys(child, keys); });
  return safe;
}

static bool OnlyConditionsReadKeys(
  JoinType join_type,
  const std::vector<std::reference_wrapper<LogicalOperator>>& path,
  std::vector<ColumnBinding> keys,
  const std::vector<ColumnBinding>& correlated_keys) {
  for (idx_t path_idx = path.size(); path_idx > 0; path_idx--) {
    auto& op = path[path_idx - 1].get();
    const auto outputs = op.GetColumnBindings();
    std::vector<ColumnBinding> derived;
    for (idx_t index = 0; index < op.expressions.size(); index++) {
      if (DoesNotObserveKeys(*op.expressions[index], keys)) {
        continue;
      }
      if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
        return false;
      }
      derived.push_back(outputs[index]);
    }
    if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
      keys = std::move(derived);
    }
  }
  return join_type != JoinType::SINGLE ||
         absl::c_all_of(keys, [&](const ColumnBinding& key) {
           return FindBindingIndex(correlated_keys, key).IsValid();
         });
}

static bool CanSubstituteKeys(
  const GeneratedDomainRef& domain, LogicalOperator& target,
  const std::vector<std::pair<std::reference_wrapper<LogicalOperator>, idx_t>>&
    path,
  const std::vector<ColumnBinding>& unpublished) {
  if (!domain.filters.empty()) {
    return false;
  }
  std::vector<ColumnBinding> keys;
  bool only_floating = true;
  for (idx_t index = 0; index < domain.output_expressions.size(); index++) {
    const auto& type = domain.output_expressions[index]->GetReturnType();
    if (EqualColumnsCanDiffer(type)) {
      keys.push_back(domain.output_bindings[index]);
      only_floating = only_floating && type.IsFloating();
    }
  }
  if (keys.empty()) {
    return false;
  }
  for (auto& expression : domain.output_expressions) {
    ColumnBinding binding;
    if (!GetBoundColumnRefBinding(*expression, binding)) {
      return false;
    }
  }
  auto published = target.GetColumnBindings();
  keys.erase(
    std::remove_if(keys.begin(), keys.end(),
                   [&](const ColumnBinding& key) {
                     return !FindBindingIndex(published, key).IsValid();
                   }),
    keys.end());
  // Only the candidate's layout is final; ancestor projection maps can still
  // await binding repair.
  for (auto entry = path.rbegin(); entry != path.rend(); ++entry) {
    if (keys.empty()) {
      return true;
    }
    auto& op = entry->first.get();
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_PROJECTION:
      case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        auto& expressions = op.type == LogicalOperatorType::LOGICAL_PROJECTION
                              ? op.expressions
                              : downCast<LogicalAggregate>(op).groups;
        auto outputs = op.GetColumnBindings();
        std::vector<ColumnBinding> aliases;
        for (idx_t index = 0; index < expressions.size(); index++) {
          ColumnBinding binding;
          if (GetBoundColumnRefBinding(*expressions[index], binding) &&
              FindBindingIndex(keys, binding).IsValid()) {
            aliases.push_back(outputs[index]);
          } else if (!DoesNotObserveKeys(*expressions[index], keys)) {
            return false;
          }
        }
        if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
          auto& aggregate = downCast<LogicalAggregate>(op);
          if (!only_floating || !aggregate.grouping_functions.empty() ||
              aggregate.grouping_sets.size() > 1 ||
              (aggregate.grouping_sets.size() == 1 &&
               aggregate.grouping_sets[0].size() != aggregate.groups.size())) {
            return false;
          }
          for (auto& expression : aggregate.expressions) {
            if (!DoesNotObserveKeys(*expression, keys)) {
              return false;
            }
          }
        }
        keys = std::move(aliases);
        break;
      }
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
        auto& join = downCast<LogicalComparisonJoin>(op);
        for (auto& condition : join.conditions) {
          ColumnBinding left, right;
          if (condition.IsEquality() &&
              GetBoundColumnRefBinding(condition.GetLHS(), left) &&
              GetBoundColumnRefBinding(condition.GetRHS(), right)) {
            continue;
          }
          if (!condition.IsComparison() ||
              !DoesNotObserveKeys(condition.GetLHS(), keys) ||
              !DoesNotObserveKeys(condition.GetRHS(), keys)) {
            return false;
          }
        }
        for (auto& expression : join.expressions) {
          if (!DoesNotObserveKeys(*expression, keys)) {
            return false;
          }
        }
        if (IsSubqueryEvidenceSide(join, entry->second)) {
          keys.clear();
        } else if (std::next(entry) == path.rend()) {
          std::erase_if(keys, [&](const ColumnBinding& key) {
            return FindBindingIndex(unpublished, key).IsValid();
          });
        }
        break;
      }
      case LogicalOperatorType::LOGICAL_WINDOW:
        if (!only_floating) {
          return false;
        }
        for (auto& expression : op.expressions) {
          auto observed = expression->Copy();
          std::erase_if(
            downCast<BoundWindowExpression>(*observed).PartitionsMutable(),
            [](const std::unique_ptr<Expression>& partition) {
              return partition->GetExpressionType() ==
                     ExpressionType::BOUND_COLUMN_REF;
            });
          if (!DoesNotObserveKeys(*observed, keys)) {
            return false;
          }
        }
        break;
      case LogicalOperatorType::LOGICAL_FILTER:
      case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
        for (auto& expression : op.expressions) {
          if (!DoesNotObserveKeys(*expression, keys)) {
            return false;
          }
        }
        break;
      case LogicalOperatorType::LOGICAL_UNION: {
        if (!only_floating && !downCast<LogicalSetOperation>(op).setop_all) {
          return false;
        }
        const auto inputs = op.children[entry->second]->GetColumnBindings();
        const auto outputs = op.GetColumnBindings();
        for (auto& key : keys) {
          const auto column = FindBindingIndex(inputs, key);
          if (!column.IsValid()) {
            return false;
          }
          key = outputs[column.GetIndex()];
        }
        break;
      }
      default:
        return false;
    }
  }
  return keys.empty();
}

static bool CanEvaluateUnmatchedRows(const LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
    case LogicalOperatorType::LOGICAL_CTE_REF:
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      break;
    case LogicalOperatorType::LOGICAL_GET:
      if (!downCast<LogicalGet>(op).GetTable()) {
        return false;
      }
      break;
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      if (downCast<LogicalComparisonJoin>(op).join_type == JoinType::SINGLE) {
        return false;
      }
      break;
    default:
      return false;
  }
  bool safe = true;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expression) {
      safe &= !ExpressionBarrier::Required(**expression) &&
              !ExpressionBarrier::Contains(**expression) &&
              !(*expression)->RequiresOrderedExecution();
    });
  if (!safe) {
    return false;
  }
  for (auto& child : op.children) {
    if (!CanEvaluateUnmatchedRows(*child)) {
      return false;
    }
  }
  return true;
}

static std::unique_ptr<Expression> CreateIsNotNull(
  std::unique_ptr<Expression> expr) {
  auto result = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
  result->GetChildrenMutable().push_back(std::move(expr));
  return result;
}

static bool RejectsNull(const Expression& filter, const Expression& column) {
  if (!BoundComparisonExpression::IsComparison(filter) ||
      ComparisonAcceptsNulls(filter.GetExpressionType())) {
    return false;
  }
  auto& comparison = downCast<BoundFunctionExpression>(filter);
  return BoundComparisonExpression::Left(comparison).Equals(column) ||
         BoundComparisonExpression::Right(comparison).Equals(column);
}

struct GeneratedDomainReplacement {
  BindingReplacementGraph bindings;
  std::vector<std::unique_ptr<Expression>> outputs;
  std::vector<std::unique_ptr<Expression>> filters;
  bool all_equality = true;

  // Each candidate is analyzed once; successful analysis consumes its copied
  // filters.
  bool Analyze(const std::vector<JoinCondition>& conditions,
               GeneratedDomainRef& domain, GeneratedDomainAction action,
               bool keys_unobserved = false) {
    std::vector<ColumnBinding> source_bindings;
    std::vector<std::unique_ptr<Expression>> source_expressions;
    std::vector<ColumnBinding> covered_bindings;
    std::vector<std::unique_ptr<Expression>> comparisons;
    for (auto& condition : conditions) {
      if (!condition.IsComparison()) {
        return false;
      }
      all_equality &= condition.IsEquality();
      auto left_index = FindDomainOutput(condition.GetLHS(), domain);
      auto right_index = FindDomainOutput(condition.GetRHS(), domain);
      if (left_index.IsValid() == right_index.IsValid()) {
        return false;
      }
      auto domain_index =
        left_index.IsValid() ? left_index.GetIndex() : right_index.GetIndex();
      auto& domain_expression = *domain.output_expressions[domain_index];
      auto& base_expression =
        left_index.IsValid() ? condition.GetRHS() : condition.GetLHS();
      ColumnBinding base_binding;
      if ((!keys_unobserved &&
           EqualColumnsCanDiffer(domain_expression.GetReturnType())) ||
          !GetBoundColumnRefBinding(base_expression, base_binding) ||
          !bindings.TryAdd(ReplacementBinding(
            domain.output_bindings[domain_index], base_binding,
            domain_expression.GetReturnType()))) {
        return false;
      }
      ColumnBinding source_binding;
      if (GetBoundColumnRefBinding(domain_expression, source_binding) &&
          FindBindingIndex(domain.source_bindings, source_binding).IsValid()) {
        if (!AddExpressionReplacement(source_bindings, source_expressions,
                                      source_binding, base_expression.Copy())) {
          return false;
        }
        covered_bindings.push_back(source_binding);
      }
      comparisons.push_back(BoundComparisonExpression::Create(
        condition.GetComparisonType(), condition.GetLHS().Copy(),
        condition.GetRHS().Copy()));
    }
    if (!CoversAllBindings(domain.source_bindings, covered_bindings)) {
      return false;
    }
    for (auto& expression : domain.output_expressions) {
      auto output = expression->Copy();
      ReplaceExpressionBindings(output, source_bindings, source_expressions);
      if (ReferencesDomain(*output, domain) || output->IsVolatile()) {
        return false;
      }
      outputs.push_back(std::move(output));
    }
    for (auto& filter : domain.filters) {
      ReplaceExpressionBindings(filter, source_bindings, source_expressions);
      // Removing the domain evaluates its predicates on previously unrelated
      // base rows.
      if (ReferencesDomain(*filter, domain) ||
          (action == GeneratedDomainAction::REMOVE &&
           (filter->CanThrow() || filter->IsVolatile()))) {
        return false;
      }
      filters.push_back(std::move(filter));
    }
    if (!all_equality) {
      for (auto& condition : conditions) {
        if (ComparisonAcceptsNulls(condition.GetComparisonType())) {
          continue;
        }
        auto& base_expression =
          FindDomainOutput(condition.GetLHS(), domain).IsValid()
            ? condition.GetRHS()
            : condition.GetLHS();
        filters.push_back(CreateIsNotNull(base_expression.Copy()));
      }
      return !domain.has_projection;
    }
    for (auto& comparison : comparisons) {
      ReplaceExpressionBindings(comparison, domain.output_bindings, outputs);
      ReplaceExpressionBindings(comparison, source_bindings,
                                source_expressions);
      if (ReferencesDomain(*comparison, domain) ||
          (action == GeneratedDomainAction::REMOVE &&
           (comparison->CanThrow() || comparison->IsVolatile()))) {
        return false;
      }
      if (IsTautologicalNotDistinctComparison(*comparison)) {
        continue;
      }
      auto& function = downCast<BoundFunctionExpression>(*comparison);
      auto& left = BoundComparisonExpression::Left(function);
      auto& right = BoundComparisonExpression::Right(function);
      if (comparison->GetExpressionType() == ExpressionType::COMPARE_EQUAL &&
          left.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
          !left.GetReturnType().IsNested() && left.Equals(right)) {
        if (absl::c_any_of(filters,
                           [&](const std::unique_ptr<Expression>& filter) {
                             return RejectsNull(*filter, left);
                           })) {
          continue;
        }
        comparison = CreateIsNotNull(left.Copy());
      }
      filters.push_back(std::move(comparison));
    }
    return true;
  }

  void Apply(Binder& binder, std::unique_ptr<LogicalOperator>& op,
             idx_t base_side, const GeneratedDomainRef& domain,
             GeneratedDomainAction action, LogicalOperator& root,
             BindingReplacementGraph& replacements) {
    if (!op->HasProjectionMap()) {
      ApplyUnprojected(op, base_side, domain, action, root, replacements);
      return;
    }
    D_ASSERT(action == GeneratedDomainAction::REMOVE);
    const auto replaces_root = &root == op.get();
    auto old_bindings = op->GetColumnBindings();
    // Preserve the published column order and width while substituting
    // generated output expressions.
    op = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(),
                                           std::move(op));
    auto boundary_replacements = CreateConstructedBindingReplacements(
      old_bindings, op->GetColumnBindings());
    auto& join = downCast<LogicalComparisonJoin>(*op->children[0]);
    join.left_projection_map.clear();
    join.right_projection_map.clear();
    BindingReplacementGraph inner_replacements;
    ApplyUnprojected(op->children[0], base_side, domain, action, *op,
                     inner_replacements);
    ColumnBindingReplacer replacer;
    boundary_replacements.AddTo(replacer);
    replacer.stop_operator = op.get();
    replacer.VisitOperator(replaces_root ? *op : root);
    replacements.Merge(boundary_replacements);
  }

  void ApplyUnprojected(std::unique_ptr<LogicalOperator>& op, idx_t base_side,
                        const GeneratedDomainRef& domain,
                        GeneratedDomainAction action, LogicalOperator& root,
                        BindingReplacementGraph& replacements) {
    const auto replaces_root = &root == op.get();
    optional_ptr<LogicalOperator> stop;
    if (action == GeneratedDomainAction::REMOVE) {
      op = std::move(op->children[base_side]);
      for (auto& filter : filters) {
        AddFilterToOperator(op, std::move(filter));
      }
    } else {
      auto& join = downCast<LogicalComparisonJoin>(*op);
      if (base_side == 1) {
        std::swap(join.children[0], join.children[1]);
        for (auto& condition : join.conditions) {
          condition.Swap();
        }
      }
      join.join_type = JoinType::SEMI;
      join.ResolveOperatorTypes();
      stop = op.get();
    }
    ColumnBindingReplacer replacer;
    bindings.AddTo(replacer);
    replacer.stop_operator = stop;
    auto& replacement_root = replaces_root ? *op : root;
    replacer.VisitOperator(replacement_root);
    ReplaceOperatorBindings(replacement_root, domain.output_bindings, outputs,
                            stop);
    replacements.Merge(bindings);
    MergeBindingExpressionReplacements(replacements, domain.output_bindings,
                                       outputs);
  }
};

class ComputedOperands {
 public:
  void Extract(Binder& binder, LogicalOperator& base,
               std::vector<JoinCondition>& conditions, idx_t base_side) {
    const auto is_computed = [&](const JoinCondition& condition) {
      if (!condition.IsComparison()) {
        return false;
      }
      auto& expr = base_side == 0 ? condition.GetLHS() : condition.GetRHS();
      return expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF &&
             !expr.IsVolatile() && !expr.CanThrow() &&
             !ExpressionBarrier::Contains(expr);
    };
    if (absl::c_none_of(conditions, is_computed)) {
      return;
    }
    table_index = binder.GenerateTableIndex();
    const auto base_bindings = base.GetColumnBindings();
    ColumnBindingReplacer replacer;
    for (idx_t i = 0; i < base_bindings.size(); i++) {
      replacer.replacement_bindings.emplace_back(
        base_bindings[i], ColumnBinding(table_index, ProjectionIndex(i)));
    }
    for (auto& condition : conditions) {
      if (!condition.IsComparison()) {
        continue;
      }
      auto& expr =
        base_side == 0 ? condition.LeftReference() : condition.RightReference();
      if (is_computed(condition)) {
        const ColumnBinding column(
          table_index,
          ProjectionIndex(base_bindings.size() + expressions.size()));
        auto reference = std::make_unique<BoundColumnRefExpression>(
          expr->GetReturnType(), column);
        expressions.push_back(std::exchange(expr, std::move(reference)));
      } else {
        replacer.VisitExpression(&expr);
      }
    }
  }

  void Apply(std::unique_ptr<LogicalOperator>& base, LogicalOperator& root,
             BindingReplacementGraph& replacements) {
    if (expressions.empty()) {
      return;
    }
    const auto old_bindings = base->GetColumnBindings();
    auto projection =
      LogicalProjection::CreateIdentity(table_index, std::move(base));
    const auto moved = CreateConstructedBindingReplacements(
      old_bindings, projection->GetColumnBindings());
    absl::c_move(expressions, std::back_inserter(projection->expressions));
    projection->ResolveOperatorTypes();
    base = std::move(projection);
    ColumnBindingReplacer replacer;
    moved.AddTo(replacer);
    replacer.stop_operator = base.get();
    replacer.VisitOperator(root);
    replacements.Merge(moved);
  }

 private:
  TableIndex table_index;
  std::vector<std::unique_ptr<Expression>> expressions;
};

static bool ColumnsAreUnique(
  LogicalOperator& op,
  const std::vector<std::unique_ptr<Expression>>& columns) {
  std::vector<ColumnBinding> keys;
  for (auto& column : columns) {
    ColumnBinding binding;
    if (GetBoundColumnRefBinding(*column, binding)) {
      keys.push_back(binding);
    }
  }
  return KeysAreUnique(op, std::move(keys));
}

static bool FormUniqueKey(
  LogicalOperator& op,
  const std::vector<std::unique_ptr<Expression>>& columns) {
  if (!ColumnsAreUnique(op, columns)) {
    return false;
  }
  for (idx_t extra = 0; extra < columns.size(); extra++) {
    std::vector<ColumnBinding> keys;
    for (idx_t i = 0; i < columns.size(); i++) {
      ColumnBinding binding;
      if (i != extra && GetBoundColumnRefBinding(*columns[i], binding)) {
        keys.push_back(binding);
      }
    }
    if (KeysAreUnique(op, std::move(keys))) {
      return false;
    }
  }
  return true;
}

class GeneratedDedupRefEliminator {
 public:
  GeneratedDedupRefEliminator(
    Binder& binder, std::unique_ptr<LogicalOperator>& correlated_op,
    TableIndex dedup_cte_index,
    const std::vector<std::unique_ptr<Expression>>& domain_columns,
    LogicalOperator& rewrite_root,
    const irs::containers::FlatHashSet<const LogicalOperator*>&
      unique_scalar_joins,
    bool reads_unkeyed_columns, bool can_throw_above,
    bool preserve_evidence_side, bool preserve_nested_evidence_side);

  idx_t Remove(BindingReplacementGraph& exported_replacements);

 private:
  std::unique_ptr<GeneratedDomainRef> GetGeneratedDedupRef(
    LogicalOperator& op, bool collect_filters = false,
    bool allow_projection = false) const;
  bool RewriteSubtree(std::unique_ptr<LogicalOperator>& op,
                      bool preserve_selected_domain,
                      BindingReplacementGraph& replacements,
                      bool under_aggregate = false,
                      bool under_evidence_side = false,
                      bool under_recursion = false);
  bool RemoveInequalityJoinConditions(
    LogicalOperator& target_op,
    const std::vector<JoinCondition>& join_conditions, idx_t dedup_idx);
  bool RewriteJoin(std::unique_ptr<LogicalOperator>& join,
                   BindingReplacementGraph& replacements,
                   GeneratedDomainAction action);
  bool CanCompareEveryRow(const LogicalOperator& base,
                          const std::vector<JoinCondition>& conditions,
                          idx_t base_side, bool filters_domain,
                          bool compares_keys) const;

 private:
  Binder& binder;
  std::unique_ptr<LogicalOperator>& correlated_op;
  LogicalComparisonJoin& correlated_join;
  TableIndex dedup_cte_index;
  const std::vector<std::unique_ptr<Expression>>& domain_columns;
  idx_t dedup_ref_count;
  LogicalOperator& rewrite_root;
  const irs::containers::FlatHashSet<const LogicalOperator*>&
    unique_scalar_joins;
  const bool reads_unkeyed_columns;
  const bool can_throw_above;
  bool preserve_evidence_side;
  bool preserve_nested_evidence_side;
  std::vector<std::pair<std::reference_wrapper<LogicalOperator>, idx_t>>
    consumer_path;
  std::vector<ColumnBinding> unpublished_bindings;
  irs::containers::FlatHashSet<TableIndex> seed_ctes;
};

GeneratedDedupRefEliminator::GeneratedDedupRefEliminator(
  Binder& binder, std::unique_ptr<LogicalOperator>& correlated_op,
  TableIndex dedup_cte_index,
  const std::vector<std::unique_ptr<Expression>>& domain_columns,
  LogicalOperator& rewrite_root,
  const irs::containers::FlatHashSet<const LogicalOperator*>&
    unique_scalar_joins,
  bool reads_unkeyed_columns, bool can_throw_above, bool preserve_evidence_side,
  bool preserve_nested_evidence_side)
  : binder(binder),
    correlated_op(correlated_op),
    correlated_join(downCast<LogicalComparisonJoin>(*correlated_op)),
    dedup_cte_index(dedup_cte_index),
    domain_columns(domain_columns),
    dedup_ref_count(CountCTERefs(*correlated_op->children[1], dedup_cte_index)),
    rewrite_root(rewrite_root),
    unique_scalar_joins(unique_scalar_joins),
    reads_unkeyed_columns(reads_unkeyed_columns),
    can_throw_above(can_throw_above),
    preserve_evidence_side(preserve_evidence_side),
    preserve_nested_evidence_side(preserve_nested_evidence_side),
    seed_ctes(FindSeedCTEs(*correlated_op->children[1])) {
  consumer_path.emplace_back(correlated_join, 1);
  const auto published = correlated_join.GetColumnBindings();
  for (auto& binding : correlated_join.children[1]->GetColumnBindings()) {
    if (!FindBindingIndex(published, binding).IsValid()) {
      unpublished_bindings.push_back(binding);
    }
  }
}

static std::unique_ptr<GeneratedDomainRef> ReadGeneratedDomainRef(
  LogicalOperator& op,
  absl::FunctionRef<std::unique_ptr<GeneratedDomainRef>(LogicalCTERef&)>
    resolve,
  bool collect_filters, bool allow_projection) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    return resolve(downCast<LogicalCTERef>(op));
  }
  if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
    auto& filter = downCast<LogicalFilter>(op);
    if (filter.HasProjectionMap() || filter.children.size() != 1) {
      return nullptr;
    }
    auto result = ReadGeneratedDomainRef(*filter.children[0], resolve,
                                         collect_filters, allow_projection);
    if (!result) {
      return nullptr;
    }
    if (collect_filters) {
      for (auto& expr : filter.expressions) {
        auto filter_expr = ComposeExpression(*expr, result->output_bindings,
                                             result->output_expressions);
        if (!filter_expr) {
          return nullptr;
        }
        result->filters.push_back(std::move(filter_expr));
      }
    }
    return result;
  }
  if (allow_projection && op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(op);
    if (projection.children.size() != 1) {
      return nullptr;
    }
    auto result = ReadGeneratedDomainRef(*projection.children[0], resolve,
                                         collect_filters, allow_projection);
    if (!result) {
      return nullptr;
    }

    auto child_bindings = result->output_bindings;
    auto child_expressions = std::move(result->output_expressions);
    result->output_bindings = projection.GetColumnBindings();
    result->output_expressions.clear();
    result->output_expressions.reserve(projection.expressions.size());
    for (auto& expr : projection.expressions) {
      auto rewritten_expr =
        ComposeExpression(*expr, child_bindings, child_expressions);
      if (!rewritten_expr) {
        return nullptr;
      }
      result->output_expressions.push_back(std::move(rewritten_expr));
    }
    result->has_projection = true;
    return result;
  }
  return nullptr;
}

static std::unique_ptr<GeneratedDomainRef> GetGeneratedDedupRef(
  LogicalOperator& op, absl::FunctionRef<bool(TableIndex)> is_dedup_cte,
  bool collect_filters, bool allow_projection) {
  auto resolve =
    [&](LogicalCTERef& cteref) -> std::unique_ptr<GeneratedDomainRef> {
    if (!is_dedup_cte(cteref.cte_index)) {
      return nullptr;
    }
    auto result = std::make_unique<GeneratedDomainRef>();
    result->cte_ref = cteref;
    result->output_bindings = cteref.GetColumnBindings();
    result->source_bindings = result->output_bindings;
    for (idx_t column = 0; column < result->output_bindings.size(); column++) {
      result->output_expressions.push_back(
        std::make_unique<BoundColumnRefExpression>(
          cteref.chunk_types[column], result->output_bindings[column]));
    }
    return result;
  };
  return ReadGeneratedDomainRef(op, resolve, collect_filters, allow_projection);
}

std::unique_ptr<GeneratedDomainRef>
GeneratedDedupRefEliminator::GetGeneratedDedupRef(LogicalOperator& op,
                                                  bool collect_filters,
                                                  bool allow_projection) const {
  return duckdb::GetGeneratedDedupRef(
    op, [&](TableIndex cte_index) { return cte_index == dedup_cte_index; },
    collect_filters, allow_projection);
}

static bool ComputesAggregates(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
         !downCast<LogicalAggregate>(op).removes_duplicates;
}

bool GeneratedDedupRefEliminator::RewriteSubtree(
  std::unique_ptr<LogicalOperator>& op, bool preserve_selected_domain,
  BindingReplacementGraph& replacements, bool under_aggregate,
  bool under_evidence_side, bool under_recursion) {
  if (op->type == LogicalOperatorType::LOGICAL_SECURE_VIEW) {
    return false;
  }
  bool rewritten = false;
  const auto child_under_aggregate = under_aggregate || ComputesAggregates(*op);
  const bool recursive = op->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE;
  const bool seeds_recursion = SeedsRecursion(*op, seed_ctes);
  for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
    auto old_child_bindings =
      ColumnBindingRewrite::CaptureChildBindings(*op, child_idx);
    BindingReplacementGraph child_replacements;
    consumer_path.emplace_back(*op, child_idx);
    auto child_rewritten = RewriteSubtree(
      op->children[child_idx], preserve_selected_domain, child_replacements,
      child_under_aggregate, under_evidence_side,
      (seeds_recursion && child_idx == 0) || (under_recursion && !recursive));
    consumer_path.pop_back();
    if (child_rewritten) {
      ColumnBindingRewrite::ApplyToChild(
        op, child_idx, std::move(old_child_bindings), child_replacements);
      replacements.Merge(child_replacements.ScopedToBoundary(
        op->children[child_idx]->GetColumnBindings()));
      rewritten = true;
    }
  }

  auto action = GeneratedDomainAction::REMOVE;
  if (under_recursion ||
      (preserve_selected_domain && (under_aggregate || under_evidence_side))) {
    action = GeneratedDomainAction::PRESERVE;
  }
  BindingReplacementGraph local_replacements;
  auto local_rewrite = RewriteJoin(op, local_replacements, action);
  if (local_rewrite) {
    replacements.Merge(local_replacements);
  }
  return rewritten || local_rewrite;
}

static bool ConsumersCanThrow(
  LogicalComparisonJoin& correlated_join,
  const std::vector<std::reference_wrapper<LogicalOperator>>& path,
  std::vector<ColumnBinding> keys) {
  std::vector<std::vector<ColumnBinding>> input_keys(path.size());
  for (idx_t path_idx = path.size(); path_idx > 0; path_idx--) {
    auto& op = path[path_idx - 1].get();
    if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
      const auto outputs = op.GetColumnBindings();
      std::vector<ColumnBinding> derived;
      for (idx_t index = 0; index < outputs.size(); index++) {
        if (!DoesNotObserveKeys(*op.expressions[index], keys)) {
          derived.push_back(outputs[index]);
        }
      }
      std::swap(keys, derived);
      input_keys[path_idx - 1] = std::move(derived);
    } else {
      input_keys[path_idx - 1] = keys;
    }
  }
  column_binding_set_t read;
  const auto add_columns = [](const Expression& expression,
                              column_binding_set_t& columns) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      expression, [&](const BoundColumnRefExpression& column) {
        columns.insert(column.Binding());
      });
  };
  for (auto& condition : correlated_join.conditions) {
    add_columns(condition.GetRHS(), read);
  }
  if (correlated_join.join_type == JoinType::SINGLE) {
    const auto outputs = correlated_join.children[1]->GetColumnBindings();
    read.insert(outputs.begin(), outputs.end());
  }
  for (idx_t path_idx = 0; path_idx < path.size(); path_idx++) {
    auto& op = path[path_idx].get();
    if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
      for (auto& expression : op.expressions) {
        if (DoesNotObserveKeys(*expression, input_keys[path_idx])) {
          continue;
        }
        if (expression->CanThrow()) {
          return true;
        }
        add_columns(*expression, read);
      }
      continue;
    }
    const auto outputs = op.GetColumnBindings();
    column_binding_set_t inputs;
    for (idx_t index = 0; index < outputs.size(); index++) {
      if (!read.contains(outputs[index])) {
        continue;
      }
      if (op.expressions[index]->CanThrow()) {
        return true;
      }
      add_columns(*op.expressions[index], inputs);
    }
    read = std::move(inputs);
  }
  return false;
}

bool GeneratedDedupRefEliminator::RemoveInequalityJoinConditions(
  LogicalOperator& target_op, const std::vector<JoinCondition>& join_conditions,
  idx_t dedup_idx) {
  auto& correlated_conditions = correlated_join.conditions;
  const auto join_type = correlated_join.join_type;
  if (dedup_ref_count != 1 ||
      correlated_conditions.size() != join_conditions.size() ||
      (join_type != JoinType::ANTI && join_type != JoinType::MARK &&
       join_type != JoinType::SEMI && join_type != JoinType::SINGLE)) {
    return false;
  }
  const bool decides_mark =
    join_type == JoinType::MARK || FiltersByMark(correlated_join);
  if ((decides_mark || join_type == JoinType::SINGLE) &&
      absl::c_none_of(join_conditions, [](const JoinCondition& condition) {
        return condition.IsEquality();
      })) {
    return false;
  }

  std::vector<ColumnBinding> traced_bindings;
  for (const auto& condition : correlated_conditions) {
    ColumnBinding binding;
    if (!condition.IsComparison() ||
        condition.GetComparisonType() !=
          ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
        !GetBoundColumnRefBinding(condition.GetRHS(), binding)) {
      return false;
    }
    traced_bindings.push_back(binding);
  }
  const auto correlated_keys = traced_bindings;

  std::vector<std::reference_wrapper<LogicalOperator>> path;
  std::reference_wrapper<LogicalOperator> current_op =
    *correlated_join.children[1];
  while (&current_op.get() != &target_op) {
    auto& op = current_op.get();
    if (op.children.size() != 1) {
      return false;
    }
    if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
      if (!FindAndReplaceBindings(traced_bindings, op.expressions,
                                  op.GetColumnBindings())) {
        return false;
      }
    } else if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
      return false;
    }
    path.push_back(op);
    current_op = *op.children[0];
  }

  if (ConsumersCanThrow(correlated_join, path, traced_bindings)) {
    return false;
  }

  constexpr bool THROUGH_EXPRESSIONS = false;
  NotNullExpressionAnalyzer nullability(binder.context, rewrite_root,
                                        THROUGH_EXPRESSIONS);
  std::vector<JoinCondition> rewritten_conditions;
  rewritten_conditions.reserve(correlated_conditions.size());
  std::vector<ColumnBinding> unequal_keys;
  for (idx_t condition_idx = 0; condition_idx < correlated_conditions.size();
       condition_idx++) {
    auto& correlated_condition = correlated_conditions[condition_idx];
    const auto entry =
      absl::c_find_if(join_conditions, [&](const JoinCondition& condition) {
        ColumnBinding binding;
        return condition.IsComparison() &&
               GetBoundColumnRefBinding(
                 dedup_idx == 0 ? condition.GetLHS() : condition.GetRHS(),
                 binding) &&
               binding == traced_bindings[condition_idx];
      });
    if (entry == join_conditions.end()) {
      return false;
    }
    auto comparison = dedup_idx == 0
                        ? entry->GetComparisonType()
                        : FlipComparisonExpression(entry->GetComparisonType());
    const bool is_equality = entry->IsEquality();
    if (!is_equality) {
      if (comparison != ExpressionType::COMPARE_DISTINCT_FROM &&
          (comparison != ExpressionType::COMPARE_NOTEQUAL ||
           (decides_mark &&
            !nullability.IsNotNull(*correlated_join.children[0],
                                   correlated_condition.GetLHS())))) {
        return false;
      }
      unequal_keys.push_back(traced_bindings[condition_idx]);
    }
    if (is_equality && decides_mark) {
      comparison = ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    } else if (join_type == JoinType::MARK) {
      comparison = ExpressionType::COMPARE_DISTINCT_FROM;
    }
    rewritten_conditions.emplace_back(
      correlated_condition.LeftReference()->Copy(),
      correlated_condition.RightReference()->Copy(), comparison);
  }
  if (!OnlyConditionsReadKeys(join_type, path, std::move(unequal_keys),
                              correlated_keys)) {
    return false;
  }
  correlated_join.conditions = std::move(rewritten_conditions);
  return true;
}

static bool CanThrowByItself(const BoundAggregateExpression& aggregate) {
  static constexpr std::array<std::string_view, 10> NEVER_THROW = {
    "any_value", "bool_and", "bool_or", "count", "count_star",
    "first",     "last",     "max",     "min",   "sum_no_overflow"};
  const auto name = aggregate.Function().GetPrimaryName();
  if (aggregate.GetChildren().size() < 2 &&
      absl::c_linear_search(NEVER_THROW, name)) {
    return false;
  }
  if ((name != "sum" && name != "avg") || aggregate.GetChildren().size() != 1) {
    return true;
  }
  const auto& type = aggregate.GetChildren()[0]->GetReturnType();
  const bool is_decimal_average =
    name == "avg" && type.id() == LogicalTypeId::DECIMAL;
  return is_decimal_average || !TypeIsNumeric(type.InternalType()) ||
         GetTypeIdSize(type.InternalType()) > sizeof(int64_t);
}

static bool ComputesWhatCanThrow(const LogicalOperator& op) {
  bool can_throw = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expression) {
      can_throw =
        can_throw || (*expression)->CanThrow() ||
        ((*expression)->GetExpressionClass() ==
           ExpressionClass::BOUND_AGGREGATE &&
         CanThrowByItself(downCast<BoundAggregateExpression>(**expression)));
    });
  return can_throw;
}

bool GeneratedDedupRefEliminator::CanCompareEveryRow(
  const LogicalOperator& base, const std::vector<JoinCondition>& conditions,
  idx_t base_side, bool filters_domain, bool compares_keys) const {
  if (can_throw_above || ComputesWhatCanThrow(correlated_join)) {
    return false;
  }
  bool under_aggregate = false;
  for (idx_t index = 1; index < consumer_path.size(); index++) {
    auto& [consumer, child_idx] = consumer_path[index];
    auto& op = consumer.get();
    if (ComputesWhatCanThrow(op)) {
      return false;
    }
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_PROJECTION:
      case LogicalOperatorType::LOGICAL_FILTER:
        break;
      case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
        under_aggregate = true;
        break;
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
        if (!GetGeneratedDedupRef(*op.children[1 - child_idx], false, true)) {
          return false;
        }
        break;
      default:
        return false;
    }
  }
  const bool passes_runtime_filter =
    absl::c_all_of(conditions, [&](const JoinCondition& condition) {
      JoinFilterPushdownColumn column;
      return JoinFilterPushdownUtil::PushdownJoinFilterExpression(
        base_side == 0 ? condition.GetLHS() : condition.GetRHS(), column);
    });
  const bool reads_scan =
    SourceOfRows(base).type == LogicalOperatorType::LOGICAL_GET;
  if ((filters_domain && !reads_scan) ||
      (!passes_runtime_filter && (under_aggregate || !reads_scan))) {
    return false;
  }
  switch (correlated_join.join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
      return compares_keys ||
             FormUniqueKey(*correlated_join.children[0], domain_columns);
    case JoinType::SINGLE:
      if (!under_aggregate) {
        return false;
      }
      [[fallthrough]];
    case JoinType::INNER:
    case JoinType::LEFT:
      return !filters_domain &&
             FormUniqueKey(*correlated_join.children[0], domain_columns);
    default:
      return false;
  }
}

static bool EqualsConstant(const Expression& expression) {
  if (expression.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
    return false;
  }
  auto& comparison = downCast<BoundFunctionExpression>(expression);
  auto& left = BoundComparisonExpression::Left(comparison);
  auto& right = BoundComparisonExpression::Right(comparison);
  ColumnBinding column;
  return (GetBoundColumnRefBinding(left, column) && right.IsFoldable()) ||
         (GetBoundColumnRefBinding(right, column) && left.IsFoldable());
}

static bool ComparesColumns(const JoinCondition& condition) {
  ColumnBinding column;
  return condition.IsComparison() &&
         GetBoundColumnRefBinding(condition.GetLHS(), column) &&
         GetBoundColumnRefBinding(condition.GetRHS(), column);
}

static bool JoinsOnDomainState(const std::vector<JoinCondition>& conditions) {
  return absl::c_all_of(conditions, [](const JoinCondition& condition) {
    return condition.IsComparison() &&
           condition.GetComparisonType() ==
             ExpressionType::COMPARE_NOT_DISTINCT_FROM;
  });
}

bool GeneratedDedupRefEliminator::RewriteJoin(
  std::unique_ptr<LogicalOperator>& op, BindingReplacementGraph& replacements,
  GeneratedDomainAction action) {
  optional_ptr<LogicalFilter> filter;
  optional_ptr<LogicalOperator> join_op = op.get();
  if (op->type == LogicalOperatorType::LOGICAL_FILTER &&
      !op->HasProjectionMap() && op->children.size() == 1 &&
      op->children[0]->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
    filter = downCast<LogicalFilter>(*op);
    join_op = op->children[0].get();
  } else if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }
  if (join_op->children.size() != 2 ||
      (action == GeneratedDomainAction::PRESERVE &&
       join_op->HasProjectionMap())) {
    return false;
  }
  auto left_domain = GetGeneratedDedupRef(*join_op->children[0], true, !filter);
  auto right_domain =
    GetGeneratedDedupRef(*join_op->children[1], true, !filter);
  if ((left_domain != nullptr) == (right_domain != nullptr)) {
    return false;
  }
  const idx_t domain_side = left_domain ? 0 : 1;
  auto domain = left_domain ? std::move(left_domain) : std::move(right_domain);
  std::vector<JoinCondition> conditions;
  std::vector<bool> consumed;
  bool filters_domain = false;
  if (filter) {
    filter->SplitPredicates();
    consumed.resize(filter->expressions.size(), false);
    for (idx_t index = 0; index < filter->expressions.size(); index++) {
      auto& expression = *filter->expressions[index];
      column_binding_set_t bindings;
      if (GetExpressionColumnBindings(expression, bindings) &&
          !bindings.empty() &&
          ChildContainsBindings(*join_op->children[domain_side], bindings)) {
        // Predicate motion and domain removal can expose expressions to
        // additional rows.
        if (!EqualsConstant(expression) ||
            (!filters_domain &&
             !CanEvaluateUnmatchedRows(*correlated_join.children[1]))) {
          return false;
        }
        domain->filters.push_back(expression.Copy());
        filters_domain = true;
        consumed[index] = true;
        continue;
      }
      if (!BoundComparisonExpression::IsComparison(expression)) {
        continue;
      }
      auto& comparison = downCast<BoundFunctionExpression>(expression);
      auto& left = BoundComparisonExpression::Left(comparison);
      auto& right = BoundComparisonExpression::Right(comparison);
      const bool left_is_key = FindDomainOutput(left, *domain).IsValid();
      if (left_is_key == FindDomainOutput(right, *domain).IsValid() ||
          ReferencesDomain(left_is_key ? right : left, *domain)) {
        continue;
      }
      conditions.emplace_back(left.Copy(), right.Copy(),
                              expression.GetExpressionType());
      if (left_is_key != (domain_side == 0)) {
        conditions.back().Swap();
      }
      consumed[index] = true;
    }
    for (idx_t index = 0; index < consumed.size(); index++) {
      if (!consumed[index] &&
          ReferencesDomain(*filter->expressions[index], *domain)) {
        return false;
      }
    }
  } else {
    auto& join = downCast<LogicalComparisonJoin>(*join_op);
    if (join.join_type != JoinType::INNER &&
        (join.join_type != JoinType::SEMI || domain_side != 1)) {
      return false;
    }
    for (auto& condition : join.conditions) {
      conditions.push_back(condition.Copy());
    }
  }
  const bool has_inequality = absl::c_any_of(
    conditions,
    [](const JoinCondition& condition) { return !condition.IsEquality(); });
  if (action == GeneratedDomainAction::PRESERVE && has_inequality) {
    return false;
  }
  const bool reads_other_columns =
    reads_unkeyed_columns && (filter || !JoinsOnDomainState(conditions));
  const bool compares_keys =
    !reads_other_columns && absl::c_all_of(conditions, ComparesColumns);
  if ((filters_domain || !compares_keys) &&
      (action == GeneratedDomainAction::PRESERVE || has_inequality ||
       !CanCompareEveryRow(*join_op->children[1 - domain_side], conditions,
                           1 - domain_side, filters_domain, compares_keys))) {
    return false;
  }
  auto& base = join_op->children[1 - domain_side];
  ComputedOperands computed;
  computed.Extract(binder, *base, conditions, 1 - domain_side);
  GeneratedDomainReplacement replacement;
  const bool keys_unobserved =
    CanSubstituteKeys(*domain, *op, consumer_path, unpublished_bindings);
  if (!replacement.Analyze(conditions, *domain, action, keys_unobserved)) {
    return false;
  }
  if (RewriteCapturesErrors(rewrite_root, *op, domain->output_bindings,
                            replacement.outputs)) {
    return false;
  }
  if (!replacement.all_equality &&
      !RemoveInequalityJoinConditions(*op, conditions, domain_side)) {
    return false;
  }
  computed.Apply(base, *correlated_op, replacements);
  if (filter) {
    auto join = std::make_unique<LogicalComparisonJoin>(JoinType::INNER);
    join->conditions = std::move(conditions);
    join->children = std::move(join_op->children);
    std::vector<std::unique_ptr<Expression>> remaining;
    for (idx_t index = 0; index < consumed.size(); index++) {
      if (!consumed[index]) {
        remaining.push_back(std::move(filter->expressions[index]));
      }
    }
    // Restore the complete tree before applying binding replacements to its
    // ancestors. Rewrite no further than the correlated join: consumers above
    // it still hold bindings whose replacement edges from enclosed CTE
    // materializations are pending, so they are rewritten at their own boundary
    // instead.
    op = std::move(join);
    replacement.Apply(binder, op, 1 - domain_side, *domain, action,
                      *correlated_op, replacements);
    for (auto& expression : remaining) {
      AddFilterToOperator(op, std::move(expression));
    }
  } else {
    replacement.Apply(binder, op, 1 - domain_side, *domain, action,
                      *correlated_op, replacements);
  }
  return true;
}

idx_t GeneratedDedupRefEliminator::Remove(
  BindingReplacementGraph& exported_replacements) {
  std::set<TableIndex> marker_indexes;
  auto preserve_selected_domain = HasDomainSelection(
    *correlated_join.children[0], marker_indexes, false, domain_columns);
  auto selected_evidence_side =
    preserve_selected_domain && preserve_evidence_side &&
    HasEvidenceSide(correlated_join.join_type) &&
    (!ContainsSubqueryJoin(*correlated_join.children[0], unique_scalar_joins) ||
     (preserve_nested_evidence_side &&
      HasSingleEqualityJoinCondition(correlated_join)));
  auto old_right_bindings = correlated_join.children[1]->GetColumnBindings();
  BindingReplacementGraph right_replacements;
  if (RewriteSubtree(correlated_join.children[1], preserve_selected_domain,
                     right_replacements, false, selected_evidence_side)) {
    ColumnBindingRewrite::ApplyToChild(
      correlated_op, 1, std::move(old_right_bindings), right_replacements);
    exported_replacements.Merge(
      right_replacements.ScopedToBoundary(correlated_op->GetColumnBindings()));
  }
  return CountCTERefs(*correlated_op->children[1], dedup_cte_index);
}

class GeneratedDomainJoinEliminator {
 public:
  GeneratedDomainJoinEliminator(
    Binder& binder, std::unique_ptr<LogicalOperator>& rewrite_root,
    const std::vector<TableIndex>& generated_dedup_cte_indexes,
    const irs::containers::FlatHashSet<TableIndex>& partial_dedup_cte_indexes,
    const std::set<TableIndex>& preserve_marker_indexes);

  bool Rewrite();

 private:
  void CollectCTEs(LogicalOperator& op);
  optional_ptr<LogicalCTE> FindCTE(TableIndex cte_index) const;
  bool TryRewrite(std::unique_ptr<LogicalOperator>& op,
                  BindingReplacementGraph& replacements,
                  bool under_aggregate = false,
                  bool under_evidence_side = false,
                  bool negated_marker_filter_above = false,
                  optional_ptr<const irs::containers::FlatHashSet<TableIndex>>
                    recursion_ctes = nullptr);
  static void CollectDefinedCTEs(
    const LogicalOperator& op,
    irs::containers::FlatHashSet<TableIndex>& result);
  bool JoinsOuterDomain(
    LogicalOperator& join,
    const irs::containers::FlatHashSet<TableIndex>& recursion_ctes) const;

  std::unique_ptr<GeneratedDomainRef> GetGeneratedDedupRef(
    LogicalOperator& op, bool collect_filters = false,
    bool allow_projection = false) const;
  std::unique_ptr<GeneratedDomainRef> GetGeneratedDomainRef(
    LogicalOperator& op) const;
  bool CTEHasSelection(TableIndex cte_index) const;
  bool CTEHasSelection(
    TableIndex cte_index,
    irs::containers::FlatHashSet<TableIndex>& seen_ctes) const;
  bool OperatorHasSelection(
    LogicalOperator& op,
    irs::containers::FlatHashSet<TableIndex>& seen_ctes) const;

  bool ContainsRecursiveCTERef(LogicalOperator& op) const;
  bool DefinesGeneratedDomain(const LogicalOperator& op) const;

  bool RemoveGeneratedDedupJoin(std::unique_ptr<LogicalOperator>& join,
                                BindingReplacementGraph& replacements,
                                bool under_aggregate, bool under_evidence_side);
  bool RemoveGeneratedDomainJoin(std::unique_ptr<LogicalOperator>& join,
                                 BindingReplacementGraph& replacements,
                                 bool under_aggregate,
                                 bool under_evidence_side);

 private:
  Binder& binder;
  std::unique_ptr<LogicalOperator>& rewrite_root;
  irs::containers::FlatHashSet<TableIndex> generated_dedup_ctes;
  const irs::containers::FlatHashSet<TableIndex>& partial_dedup_ctes;
  const std::set<TableIndex>& preserve_marker_indexes;
  irs::containers::FlatHashMap<TableIndex, std::reference_wrapper<LogicalCTE>>
    ctes;
  bool has_recursive_cte = false;
  irs::containers::FlatHashSet<TableIndex> seed_ctes;
};

GeneratedDomainJoinEliminator::GeneratedDomainJoinEliminator(
  Binder& binder, std::unique_ptr<LogicalOperator>& rewrite_root,
  const std::vector<TableIndex>& generated_dedup_cte_indexes,
  const irs::containers::FlatHashSet<TableIndex>& partial_dedup_cte_indexes,
  const std::set<TableIndex>& preserve_marker_indexes)
  : binder(binder),
    rewrite_root(rewrite_root),
    generated_dedup_ctes(generated_dedup_cte_indexes.begin(),
                         generated_dedup_cte_indexes.end()),
    partial_dedup_ctes(partial_dedup_cte_indexes),
    preserve_marker_indexes(preserve_marker_indexes) {}

void GeneratedDomainJoinEliminator::CollectCTEs(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
      op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    auto& cte = downCast<LogicalCTE>(op);
    ctes.emplace(cte.table_index, cte);
    has_recursive_cte = has_recursive_cte ||
                        op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE;
  }
  for (auto& child : op.children) {
    CollectCTEs(*child);
  }
}

optional_ptr<LogicalCTE> GeneratedDomainJoinEliminator::FindCTE(
  TableIndex cte_index) const {
  auto entry = ctes.find(cte_index);
  if (entry == ctes.end()) {
    return nullptr;
  }
  return entry->second.get();
}

bool GeneratedDomainJoinEliminator::CTEHasSelection(
  TableIndex cte_index) const {
  irs::containers::FlatHashSet<TableIndex> seen_ctes;
  return CTEHasSelection(cte_index, seen_ctes);
}

bool GeneratedDomainJoinEliminator::CTEHasSelection(
  TableIndex cte_index,
  irs::containers::FlatHashSet<TableIndex>& seen_ctes) const {
  if (!seen_ctes.insert(cte_index).second) {
    return false;
  }
  auto cte = FindCTE(cte_index);
  if (!cte || cte->children.empty()) {
    return false;
  }
  return OperatorHasSelection(*cte->children[0], seen_ctes);
}

bool GeneratedDomainJoinEliminator::OperatorHasSelection(
  LogicalOperator& op,
  irs::containers::FlatHashSet<TableIndex>& seen_ctes) const {
  if (NodeHasSelection(op)) {
    return true;
  }
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    return CTEHasSelection(downCast<LogicalCTERef>(op).cte_index, seen_ctes);
  }
  for (auto& child : op.children) {
    if (OperatorHasSelection(*child, seen_ctes)) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<GeneratedDomainRef>
GeneratedDomainJoinEliminator::GetGeneratedDedupRef(
  LogicalOperator& op, bool collect_filters, bool allow_projection) const {
  return duckdb::GetGeneratedDedupRef(
    op,
    [&](TableIndex cte_index) {
      return generated_dedup_ctes.contains(cte_index);
    },
    collect_filters, allow_projection);
}

std::unique_ptr<GeneratedDomainRef>
GeneratedDomainJoinEliminator::GetGeneratedDomainRef(
  LogicalOperator& op) const {
  auto resolve =
    [&](LogicalCTERef& cteref) -> std::unique_ptr<GeneratedDomainRef> {
    if (generated_dedup_ctes.contains(cteref.cte_index)) {
      return nullptr;
    }

    auto cte = FindCTE(cteref.cte_index);
    if (!cte || cte->children.empty()) {
      return nullptr;
    }
    if (cte->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
      return nullptr;
    }
    auto result = GetGeneratedDedupRef(*cte->children[0], true, true);
    if (!result ||
        result->output_expressions.size() != cteref.chunk_types.size()) {
      return nullptr;
    }

    result->cte_ref = cteref;
    result->output_bindings = cteref.GetColumnBindings();
    result->has_selection = CTEHasSelection(cteref.cte_index);
    return result;
  };
  return ReadGeneratedDomainRef(op, resolve, true, true);
}

bool GeneratedDomainJoinEliminator::DefinesGeneratedDomain(
  const LogicalOperator& op) const {
  return op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
         generated_dedup_ctes.contains(
           downCast<LogicalMaterializedCTE>(op).table_index);
}

bool GeneratedDomainJoinEliminator::ContainsRecursiveCTERef(
  LogicalOperator& op) const {
  if (!has_recursive_cte) {
    return false;
  }
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto cte = FindCTE(downCast<LogicalCTERef>(op).cte_index);
    if (cte) {
      return cte->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE;
    }
  }
  for (auto& child : op.children) {
    if (ContainsRecursiveCTERef(*child)) {
      return true;
    }
  }
  return false;
}

bool GeneratedDomainJoinEliminator::RemoveGeneratedDedupJoin(
  std::unique_ptr<LogicalOperator>& join, BindingReplacementGraph& replacements,
  bool under_aggregate, bool under_evidence_side) {
  auto& comparison_join = downCast<LogicalComparisonJoin>(*join);
  if (comparison_join.join_type != JoinType::INNER &&
      comparison_join.join_type != JoinType::SEMI) {
    return false;
  }

  auto left_generated = GetGeneratedDedupRef(*join->children[0], true, true);
  auto right_generated = GetGeneratedDedupRef(*join->children[1], true, true);
  if ((left_generated != nullptr) == (right_generated != nullptr) ||
      (comparison_join.join_type == JoinType::SEMI && !right_generated)) {
    return false;
  }
  const idx_t dedup_idx = left_generated ? 0 : 1;
  if (ContainsRecursiveCTERef(*join->children[1 - dedup_idx])) {
    return false;
  }
  auto dedup_ref =
    left_generated ? std::move(left_generated) : std::move(right_generated);
  if ((under_aggregate || under_evidence_side) &&
      CTEHasSelection(dedup_ref->cte_ref->cte_index)) {
    // The first CTE rewrite can preserve selected domains below aggregates or
    // existence checks as regular joins. Do not substitute that selected
    // generated CTE away in the cleanup pass.
    return false;
  }
  if (partial_dedup_ctes.contains(dedup_ref->cte_ref->cte_index) &&
      !JoinsOnDomainState(comparison_join.conditions)) {
    return false;
  }

  GeneratedDomainReplacement replacement;
  const bool keys_unobserved =
    comparison_join.join_type == JoinType::SEMI && dedup_ref->filters.empty();
  if (!replacement.Analyze(comparison_join.conditions, *dedup_ref,
                           GeneratedDomainAction::REMOVE, keys_unobserved) ||
      !replacement.all_equality ||
      RewriteCapturesErrors(*rewrite_root, *join, dedup_ref->output_bindings,
                            replacement.outputs)) {
    return false;
  }
  replacement.Apply(binder, join, 1 - dedup_idx, *dedup_ref,
                    GeneratedDomainAction::REMOVE, *rewrite_root, replacements);
  return true;
}

bool GeneratedDomainJoinEliminator::RemoveGeneratedDomainJoin(
  std::unique_ptr<LogicalOperator>& join, BindingReplacementGraph& replacements,
  bool under_aggregate, bool under_evidence_side) {
  auto& comparison_join = downCast<LogicalComparisonJoin>(*join);
  if (comparison_join.join_type != JoinType::INNER) {
    return false;
  }

  auto left_generated = GetGeneratedDedupRef(*join->children[0], false, true);
  auto right_generated = GetGeneratedDedupRef(*join->children[1], false, true);
  if ((left_generated != nullptr) == (right_generated != nullptr)) {
    return false;
  }

  const idx_t generated_idx = left_generated ? 0 : 1;
  auto generated_ref =
    left_generated ? std::move(left_generated) : std::move(right_generated);
  auto domain_ref = GetGeneratedDomainRef(*join->children[1 - generated_idx]);
  if (!domain_ref) {
    return false;
  }
  if ((under_aggregate || under_evidence_side) &&
      (domain_ref->has_selection || !domain_ref->filters.empty())) {
    // Same invariant as above: selected domains below aggregates or existence
    // checks are part of the physical reduction.
    return false;
  }

  for (auto& condition : comparison_join.conditions) {
    if (!condition.IsComparison()) {
      return false;
    }
    auto& base_expression =
      generated_idx == 0 ? condition.GetLHS() : condition.GetRHS();
    if (!FindDomainOutput(base_expression, *generated_ref).IsValid()) {
      return false;
    }
  }
  GeneratedDomainReplacement replacement;
  if (!replacement.Analyze(comparison_join.conditions, *domain_ref,
                           GeneratedDomainAction::REMOVE) ||
      !replacement.all_equality ||
      RewriteCapturesErrors(*rewrite_root, *join, domain_ref->output_bindings,
                            replacement.outputs)) {
    return false;
  }
  replacement.Apply(binder, join, generated_idx, *domain_ref,
                    GeneratedDomainAction::REMOVE, *rewrite_root, replacements);
  return true;
}

void GeneratedDomainJoinEliminator::CollectDefinedCTEs(
  const LogicalOperator& op, irs::containers::FlatHashSet<TableIndex>& result) {
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
      op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    result.insert(downCast<LogicalCTE>(op).table_index);
  }
  for (auto& child : op.children) {
    CollectDefinedCTEs(*child, result);
  }
}

bool GeneratedDomainJoinEliminator::JoinsOuterDomain(
  LogicalOperator& join,
  const irs::containers::FlatHashSet<TableIndex>& recursion_ctes) const {
  return absl::c_any_of(join.children, [&](const auto& child) {
    const auto keys = GetGeneratedDedupRef(*child, false, true);
    return keys && !recursion_ctes.contains(keys->cte_ref->cte_index);
  });
}

bool GeneratedDomainJoinEliminator::TryRewrite(
  std::unique_ptr<LogicalOperator>& op, BindingReplacementGraph& replacements,
  bool under_aggregate, bool under_evidence_side,
  bool negated_marker_filter_above,
  optional_ptr<const irs::containers::FlatHashSet<TableIndex>> recursion_ctes) {
  if (op->type == LogicalOperatorType::LOGICAL_SECURE_VIEW) {
    return false;
  }
  const bool recursive = op->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE;
  const bool seeds_recursion = SeedsRecursion(*op, seed_ctes);
  irs::containers::FlatHashSet<TableIndex> local_ctes;
  if (seeds_recursion) {
    CollectDefinedCTEs(*op->children[0], local_ctes);
  }
  bool changed = false;
  const auto child_under_aggregate = under_aggregate || ComputesAggregates(*op);
  for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
    auto& child = op->children[child_idx];
    auto old_child_bindings =
      ColumnBindingRewrite::CaptureChildBindings(*op, child_idx);
    auto child_under_evidence_side = under_evidence_side;
    if (negated_marker_filter_above && IsEvidenceSide(*op, child_idx)) {
      child_under_evidence_side = true;
    } else if (!under_evidence_side &&
               op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
      auto& join = downCast<LogicalComparisonJoin>(*op);
      const auto preserve_mark_evidence =
        join.join_type == JoinType::MARK &&
        preserve_marker_indexes.find(join.mark_index) !=
          preserve_marker_indexes.end();
      if (((join.join_type == JoinType::ANTI && !FiltersByMark(join)) ||
           join.join_type == JoinType::RIGHT_ANTI || preserve_mark_evidence) &&
          IsEvidenceSide(*op, child_idx)) {
        child_under_evidence_side = true;
      }
    }

    bool child_negated_marker_filter_above = false;
    if (child->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
      auto& join = downCast<LogicalComparisonJoin>(*child);
      if (FiltersByMark(join)) {
        child_negated_marker_filter_above =
          join.join_type == JoinType::ANTI && !DefinesGeneratedDomain(*op);
      } else if (op->type == LogicalOperatorType::LOGICAL_FILTER &&
                 child_idx == 0) {
        child_negated_marker_filter_above =
          FilterNegatesMarker(downCast<LogicalFilter>(*op), join);
      }
    }

    auto child_recursion_ctes = recursive ? nullptr : recursion_ctes;
    if (seeds_recursion && child_idx == 0) {
      child_recursion_ctes = &local_ctes;
    }
    BindingReplacementGraph child_replacements;
    if (TryRewrite(child, child_replacements, child_under_aggregate,
                   child_under_evidence_side, child_negated_marker_filter_above,
                   child_recursion_ctes)) {
      ColumnBindingRewrite::ApplyToChild(
        op, child_idx, std::move(old_child_bindings), child_replacements);
      replacements.Merge(child_replacements.ScopedToBoundary(
        op->children[child_idx]->GetColumnBindings()));
      changed = true;
    }
  }
  if (op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
      (recursion_ctes && JoinsOuterDomain(*op, *recursion_ctes))) {
    return changed;
  }
  return RemoveGeneratedDomainJoin(op, replacements, under_aggregate,
                                   under_evidence_side) ||
         RemoveGeneratedDedupJoin(op, replacements, under_aggregate,
                                  under_evidence_side) ||
         changed;
}

bool GeneratedDomainJoinEliminator::Rewrite() {
  if (generated_dedup_ctes.empty()) {
    return false;
  }

  bool changed = false;
  while (true) {
    binder.context.InterruptCheck();
    ctes.clear();
    has_recursive_cte = false;
    CollectCTEs(*rewrite_root);
    seed_ctes = FindSeedCTEs(*rewrite_root);
    BindingReplacementGraph replacements;
    if (!TryRewrite(rewrite_root, replacements)) {
      break;
    }
    changed = true;
  }
  return changed;
}

static bool HasPartitionedRecursiveReferences(LogicalOperator& op,
                                              const LogicalRecursiveCTE& cte) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& ref = downCast<LogicalCTERef>(op);
    if (ref.cte_index == cte.table_index &&
        ref.correlated_columns != cte.correlated_columns.size()) {
      return false;
    }
  }
  for (auto& child : op.children) {
    if (!HasPartitionedRecursiveReferences(*child, cte)) {
      return false;
    }
  }
  return true;
}

static bool HasPartitionedRecursiveKeys(LogicalRecursiveCTE& cte) {
  if (cte.key_targets.empty() && !cte.ref_recurring) {
    return true;
  }
  if (cte.correlated_columns.empty() ||
      cte.column_count < cte.correlated_columns.size()) {
    return false;
  }
  // Decorrelation appends the correlation tuple to both recursive rows and
  // USING KEY targets.
  const auto offset = cte.column_count - cte.correlated_columns.size();
  for (idx_t i = offset; i < cte.column_count; i++) {
    bool found = false;
    for (auto& key : cte.key_targets) {
      if (key->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
          downCast<BoundColumnRefExpression>(*key).Binding() ==
            ColumnBinding(cte.table_index, ProjectionIndex(i))) {
        found = true;
        break;
      }
    }
    if (!found) {
      return false;
    }
  }
  return HasPartitionedRecursiveReferences(*cte.children[1], cte);
}

// Decorrelation partitions the RHS by its domain. Only retain this fact for
// repeatable, locally owned inputs.
static bool CanRestrictCorrelationDomain(
  LogicalOperator& op, irs::containers::FlatHashSet<TableIndex>& local_ctes) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET: {
      // a table in-out function without a final step turns each input row into
      // rows of its own
      auto& get = downCast<LogicalGet>(op);
      auto& function = get.function;
      const bool row_by_row =
        function.in_out_function && !function.in_out_function_final &&
        function.stability &&
        *function.stability != FunctionStability::VOLATILE;
      if (!get.children.empty() && !row_by_row) {
        return false;
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
      auto& cte = downCast<LogicalRecursiveCTE>(op);
      if (!HasPartitionedRecursiveKeys(cte)) {
        return false;
      }
      local_ctes.insert(cte.table_index);
      break;
    }
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      local_ctes.insert(downCast<LogicalMaterializedCTE>(op).table_index);
      break;
    case LogicalOperatorType::LOGICAL_CTE_REF:
      if (!local_ctes.count(downCast<LogicalCTERef>(op).cte_index)) {
        return false;
      }
      break;
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
    case LogicalOperatorType::LOGICAL_WINDOW:
    case LogicalOperatorType::LOGICAL_LIMIT:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_CHUNK_GET:
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      break;
    default:
      return false;
  }
  bool repeatable = true;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](std::unique_ptr<Expression>* expr) {
      repeatable &= !(*expr)->IsVolatile() &&
                    !(*expr)->RequiresOrderedExecution() &&
                    !ExpressionBarrier::Contains(**expr);
    });
  if (!repeatable) {
    return false;
  }
  for (auto& child : op.children) {
    if (!CanRestrictCorrelationDomain(*child, local_ctes)) {
      return false;
    }
  }
  return true;
}

DependentJoinCTERewriter::DependentJoinCTERewriter(Binder& binder)
  : binder(binder) {
  eliminate_domains = !Optimizer::OptimizerDisabled(
    binder.context, OptimizerType::DOMAIN_ELIMINATION);
}

static void RetargetDomainRefs(LogicalOperator& op, TableIndex original,
                               TableIndex shared) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
      downCast<LogicalCTERef>(op).cte_index == original) {
    downCast<LogicalCTERef>(op).cte_index = shared;
  }
  for (auto& child : op.children) {
    RetargetDomainRefs(*child, original, shared);
  }
}

struct DependentJoinCTERewriter::RewriteResult {
  BindingReplacementGraph replacements;
  // The deduplicated correlation keys of this MARK, if both the producer and
  // its restriction survived.
  optional_ptr<LogicalMaterializedCTE> mark_domain;
  bool selects_lookups = false;
};

namespace {

class OuterRowsInPlaceOfKeys {
 public:
  OuterRowsInPlaceOfKeys(
    Binder& binder, LogicalComparisonJoin& join, TableIndex keys_index,
    const std::vector<std::unique_ptr<Expression>>& key_columns)
    : binder(binder),
      join(join),
      keys_index(keys_index),
      key_columns(key_columns) {}

  std::unique_ptr<LogicalOperator> TryRewrite(
    BindingReplacementGraph& replacements) {
    if (join.join_type != JoinType::INNER || !JoinsOnKeysOnly() ||
        !ColumnsAreUnique(*join.children[0], key_columns) ||
        !FindKeys(join.children[1]) || !has_equality) {
      return nullptr;
    }
    const auto old_outputs = join.GetColumnBindings();
    const auto outer_columns = join.children[0]->GetColumnBindings();
    join.children[0]->ResolveOperatorTypes();
    const auto outer_types = join.children[0]->types;

    ColumnBindingReplacer key_replacer;
    key_replacer.AddReplacements((*keys_slot)->GetColumnBindings(),
                                 KeySources());
    column_binding_map_t<ColumnBinding> current;
    for (idx_t i = 0; i < key_columns.size(); i++) {
      current.emplace((*keys_slot)->GetColumnBindings()[i], KeySources()[i]);
    }
    for (auto& column : outer_columns) {
      current.emplace(column, column);
    }
    *keys_slot = std::move(join.children[0]);
    for (auto op = path.rbegin(); op != path.rend(); ++op) {
      key_replacer.VisitOperatorBindings(*op);
      if (op->get().type != LogicalOperatorType::LOGICAL_PROJECTION) {
        continue;
      }
      auto& projection = downCast<LogicalProjection>(op->get());
      for (idx_t i = 0; i < outer_columns.size(); i++) {
        const ColumnBinding output(
          projection.table_index,
          ProjectionIndex(projection.expressions.size()));
        projection.expressions.push_back(
          std::make_unique<BoundColumnRefExpression>(
            outer_types[i], current[outer_columns[i]]));
        current[outer_columns[i]] = output;
      }
      key_replacer = ColumnBindingReplacer();
    }

    auto result = std::make_unique<LogicalProjection>(
      binder.GenerateTableIndex(), std::vector<std::unique_ptr<Expression>>());
    result->children.push_back(std::move(join.children[1]));
    result->children[0]->ResolveOperatorTypes();
    const auto inputs = result->children[0]->GetColumnBindings();
    for (auto& output : old_outputs) {
      const auto entry = current.find(output);
      const auto source = entry == current.end() ? output : entry->second;
      const auto index = FindBindingIndex(inputs, source);
      D_ASSERT(index.IsValid());
      replacements.Add(
        output, ColumnBinding(result->table_index,
                              ProjectionIndex(result->expressions.size())));
      result->expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        result->children[0]->types[index.GetIndex()], source));
    }
    return result;
  }

 private:
  std::vector<ColumnBinding> KeySources() const {
    std::vector<ColumnBinding> result;
    for (auto& column : key_columns) {
      result.push_back(downCast<BoundColumnRefExpression>(*column).Binding());
    }
    return result;
  }

  bool JoinsOnKeysOnly() const {
    return join.conditions.size() == key_columns.size() &&
           absl::c_all_of(join.conditions, [&](const JoinCondition& condition) {
             return condition.IsEquality() &&
                    absl::c_any_of(key_columns, [&](const auto& column) {
                      return column->GetExpressionClass() ==
                               ExpressionClass::BOUND_COLUMN_REF &&
                             condition.GetLHS().Equals(*column);
                    });
           });
  }

  bool ReadsKeys(const Expression& expr) const {
    bool reads_keys = false;
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      expr, [&](const BoundColumnRefExpression& column) {
        reads_keys = reads_keys || keys.contains(column.Binding());
      });
    return reads_keys;
  }

  bool ReadsOnlyKeys(const Expression& expr) const {
    bool reads_other = false;
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      expr, [&](const BoundColumnRefExpression& column) {
        reads_other = reads_other || !keys.contains(column.Binding());
      });
    return !reads_other;
  }

  bool IsExpensiveKey(const Expression& expr) const {
    return ReadsKeys(expr) &&
           ExpressionHeuristics::Cost(expr) >= ExpressionHeuristics::EXPENSIVE;
  }

  bool AcceptCondition(const Expression& expr) {
    if (!ReadsKeys(expr)) {
      return true;
    }
    if (ReadsOnlyKeys(expr)) {
      return !IsExpensiveKey(expr);
    }
    if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
      return !ExpressionIterator::AnyChild(
        expr, [&](const Expression& child) { return !AcceptCondition(child); });
    }
    if (expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
      return false;
    }
    auto& comparison = downCast<BoundFunctionExpression>(expr);
    return AcceptEquality(BoundComparisonExpression::Left(comparison),
                          BoundComparisonExpression::Right(comparison));
  }

  bool AcceptEquality(const Expression& left, const Expression& right) {
    const bool compares_sides = (ReadsOnlyKeys(left) && !ReadsKeys(right)) ||
                                (ReadsOnlyKeys(right) && !ReadsKeys(left));
    has_equality = has_equality || compares_sides;
    return compares_sides && !IsExpensiveKey(left) && !IsExpensiveKey(right);
  }

  bool AcceptConditions(LogicalOperator& op) {
    if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
      return absl::c_none_of(op.expressions,
                             [&](const std::unique_ptr<Expression>& expr) {
                               return (ReadsKeys(*expr) || expr->CanThrow()) &&
                                      ExpressionHeuristics::Cost(*expr) >=
                                        ExpressionHeuristics::EXPENSIVE;
                             });
    }
    if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
      return absl::c_all_of(op.expressions,
                            [&](const std::unique_ptr<Expression>& expr) {
                              return AcceptCondition(*expr);
                            });
    }
    if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
      return true;
    }
    return absl::c_all_of(
      downCast<LogicalComparisonJoin>(op).conditions,
      [&](const JoinCondition& condition) {
        if (!condition.IsComparison()) {
          return AcceptCondition(condition.GetJoinExpression());
        }
        if (!ReadsKeys(condition.GetLHS()) && !ReadsKeys(condition.GetRHS())) {
          return true;
        }
        return condition.IsEquality() &&
               AcceptEquality(condition.GetLHS(), condition.GetRHS());
      });
  }

  bool FindKeys(std::unique_ptr<LogicalOperator>& op) {
    StackDepth::Check();
    if (op->type == LogicalOperatorType::LOGICAL_CTE_REF &&
        downCast<LogicalCTERef>(*op).cte_index == keys_index) {
      for (auto& binding : op->GetColumnBindings()) {
        keys.insert(binding);
      }
      keys_slot = &op;
      return keys.size() == key_columns.size();
    }
    const bool is_projection =
      op->type == LogicalOperatorType::LOGICAL_PROJECTION;
    if ((!is_projection && op->type != LogicalOperatorType::LOGICAL_FILTER &&
         !IsPlainInnerJoin(*op)) ||
        op->HasProjectionMap()) {
      return false;
    }
    bool can_move = true;
    LogicalOperatorVisitor::EnumerateExpressions(
      *op, [&](std::unique_ptr<Expression>* expr) {
        can_move = can_move && !(*expr)->IsVolatile() &&
                   !ExpressionBarrier::Contains(**expr);
      });
    if (!can_move) {
      return false;
    }
    path.emplace_back(*op);
    bool found = false;
    for (auto& child : op->children) {
      found = found || FindKeys(child);
    }
    if (!found) {
      path.pop_back();
      return false;
    }
    if (!AcceptConditions(*op)) {
      return false;
    }
    if (is_projection) {
      const auto outputs = op->GetColumnBindings();
      for (idx_t i = 0; i < outputs.size(); i++) {
        ColumnBinding source;
        if (GetBoundColumnRefBinding(*op->expressions[i], source) &&
            keys.contains(source)) {
          keys.insert(outputs[i]);
        }
      }
    }
    return true;
  }

  Binder& binder;
  LogicalComparisonJoin& join;
  const TableIndex keys_index;
  const std::vector<std::unique_ptr<Expression>>& key_columns;
  column_binding_set_t keys;
  std::vector<std::reference_wrapper<LogicalOperator>> path;
  std::unique_ptr<LogicalOperator>* keys_slot = nullptr;
  bool has_equality = false;
};

}  // namespace

DependentJoinCTERewriter::RewriteResult
DependentJoinCTERewriter::MaterializeDomain(
  std::unique_ptr<LogicalOperator>& plan,
  const std::unique_ptr<LogicalOperator>& rewrite_root,
  NullRejection filter_above, bool can_throw_above, bool conditions_stay_above,
  bool preserve_evidence_side, bool preserve_nested_evidence_side,
  optional_ptr<LogicalMaterializedCTE> input_domain) {
  RewriteResult result;
  auto dependent_join = downCast<LogicalDependentJoin>(std::move(plan));
  D_ASSERT(dependent_join->IsFlattened());
  const auto dedup_cte_index = dependent_join->domain_index;
  const auto domain_columns = std::move(dependent_join->domain_columns);
  const bool reads_unkeyed_columns = dependent_join->reads_unkeyed_columns;
  plan = LogicalDependentJoin::ToComparisonJoin(std::move(dependent_join));

  auto& join = downCast<LogicalComparisonJoin>(*plan);
  join.computes_value_above = reads_unkeyed_columns;
  idx_t dedup_ref_count;
  if (eliminate_domains) {
    auto domain_elimination_timer =
      QueryProfiler::Get(binder.context)
        .StartTimerInternal(DOMAIN_ELIMINATION_PROFILER_KEY);
    GeneratedDedupRefEliminator eliminator(
      binder, plan, dedup_cte_index, domain_columns, *rewrite_root,
      unique_scalar_joins, reads_unkeyed_columns, can_throw_above,
      preserve_evidence_side, preserve_nested_evidence_side);
    dedup_ref_count = eliminator.Remove(result.replacements);
    if (join.join_type == JoinType::SINGLE && MatchesAtMostOneRow(join)) {
      const bool is_grouped =
        SourceOfRows(*join.children[1]).type ==
        LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
      if (!is_grouped) {
        unique_scalar_joins.insert(&join);
      }
      const bool selects_lookups =
        filter_above == NullRejection::COMPARISON && !can_throw_above;
      if (is_grouped ? filter_above != NullRejection::NONE : selects_lookups) {
        join.join_type = JoinType::INNER;
        result.selects_lookups = !is_grouped;
      } else if (is_grouped) {
        join.join_type = JoinType::LEFT;
      }
    }
    if (dedup_ref_count == 1 && !can_throw_above) {
      OuterRowsInPlaceOfKeys outer_rows(binder, join, dedup_cte_index,
                                        domain_columns);
      if (auto rewritten = outer_rows.TryRewrite(result.replacements)) {
        plan = std::move(rewritten);
        return result;
      }
    }
  } else {
    dedup_ref_count = CountCTERefs(*plan->children[1], dedup_cte_index);
  }
  if (dedup_ref_count == 0) {
    return result;
  }
  irs::containers::FlatHashSet<TableIndex> local_ctes{dedup_cte_index};
  const bool requires_left_row =
    join.join_type == JoinType::INNER || join.join_type == JoinType::LEFT ||
    join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI ||
    join.join_type == JoinType::MARK || join.join_type == JoinType::SINGLE;
  // Only RHS partitions are removed; ordinary filter pushdown handles the
  // producer.
  const bool can_restrict_input =
    requires_left_row &&
    CanRestrictCorrelationDomain(*plan->children[1], local_ctes);

  const auto keep_conditions_above =
    [&](std::unique_ptr<LogicalOperator> rows) {
      if (!conditions_stay_above) {
        return rows;
      }
      const auto old_bindings = rows->GetColumnBindings();
      std::unique_ptr<LogicalOperator> projection =
        LogicalProjection::CreateIdentity(binder.GenerateTableIndex(),
                                          std::move(rows));
      result.replacements.Merge(CreateConstructedBindingReplacements(
        old_bindings, projection->GetColumnBindings()));
      return projection;
    };

  auto& input = plan->children[0];
  if (input_domain && can_restrict_input &&
      input->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
      input->children[1].get() == input_domain.get()) {
    D_ASSERT(join.join_type == JoinType::MARK &&
             input_domain->column_count == domain_columns.size());
    RetargetDomainRefs(*plan->children[1], dedup_cte_index,
                       input_domain->table_index);
    // Attach this MARK above the previous MARK, inside the same domain's
    // continuation.
    auto materialized_input = std::move(input);
    input = std::move(input_domain->children[1]);
    input_domain->children[1] = keep_conditions_above(std::move(plan));
    plan = std::move(materialized_input);
    result.mark_domain = input_domain;
    return result;
  }
  generated_dedup_cte_indexes.push_back(dedup_cte_index);
  if (reads_unkeyed_columns) {
    partial_dedup_cte_indexes.insert(dedup_cte_index);
  }
  auto left_bindings = plan->children[0]->GetColumnBindings();
  std::vector<idx_t> dedup_column_indices;
  dedup_column_indices.reserve(domain_columns.size());
  for (auto& expr : domain_columns) {
    dedup_column_indices.push_back(
      FindBindingIndex(left_bindings,
                       downCast<BoundColumnRefExpression>(*expr).Binding())
        .GetIndex());
  }

  FindJoinsThatSelectRows(*plan->children[0]);
  auto left_column_count = left_bindings.size();
  auto cte_source_bindings = left_bindings;
  auto cte_source = LogicalProjection::CreateIdentity(
    binder.GenerateTableIndex(), std::move(plan->children[0]));
  cte_source->ResolveOperatorTypes();
  auto left_types = cte_source->types;

  auto cte_index = binder.GenerateTableIndex();
  auto left_cte_ref_index = binder.GenerateTableIndex();
  auto left_cte_ref = std::make_unique<LogicalCTERef>(
    left_cte_ref_index, cte_index, left_types,
    GenerateCTEColumnNames(left_column_count, "__correlated_column_"));
  auto new_left_bindings = left_cte_ref->GetColumnBindings();
  auto binding_replacements = CreateConstructedBindingReplacements(
    cte_source_bindings, new_left_bindings);
  result.replacements.Merge(binding_replacements);

  plan->children[0] = std::move(left_cte_ref);
  ColumnBindingReplacer replacer;
  binding_replacements.AddTo(replacer);
  replacer.stop_operator = plan->children[1];
  replacer.VisitOperator(*plan);

  auto dedup_group_index = binder.GenerateTableIndex();
  auto dedup_aggregate_index = binder.GenerateTableIndex();
  auto dedup = std::make_unique<LogicalAggregate>(
    dedup_group_index, dedup_aggregate_index,
    std::vector<std::unique_ptr<Expression>>());
  auto dedup_child_index = binder.GenerateTableIndex();
  auto dedup_child = std::make_unique<LogicalCTERef>(
    dedup_child_index, cte_index, left_types,
    GenerateCTEColumnNames(left_column_count, "__correlated_column_"));
  auto dedup_child_bindings = dedup_child->GetColumnBindings();
  for (idx_t i = 0; i < domain_columns.size(); i++) {
    auto& column = *domain_columns[i];
    auto colref = std::make_unique<BoundColumnRefExpression>(
      column.GetName(), column.GetReturnType(),
      dedup_child_bindings[dedup_column_indices[i]]);
    ColumnBinding::PushExpression(dedup->groups, std::move(colref));
  }
  dedup->children.push_back(std::move(dedup_child));

  auto dedup_cte = std::make_unique<LogicalMaterializedCTE>(
    Identifier(absl::StrCat("__correlated_keys_", dedup_cte_index.index)),
    dedup_cte_index, domain_columns.size(), std::move(dedup),
    keep_conditions_above(std::move(plan)),
    CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
  if (can_restrict_input && join.join_type == JoinType::MARK) {
    result.mark_domain = dedup_cte.get();
  }
  auto cte = std::make_unique<LogicalMaterializedCTE>(
    Identifier(absl::StrCat("__correlated_rows_", cte_index.index)), cte_index,
    left_column_count, std::move(cte_source), std::move(dedup_cte),
    CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
  outer_rows_cte_indexes.insert(cte_index);
  if (can_restrict_input) {
    cte->filter_dependency = std::make_unique<CTEFilterDependency>(
      left_cte_ref_index, dedup_child_index);
  }
  plan = std::move(cte);
  return result;
}

static optional_ptr<const Expression> GetProtectedExistenceKey(
  const LogicalDependentJoin& join,
  const std::set<TableIndex>& protected_marks) {
  // ANY adds a value comparison after the correlation conditions. Keep its
  // evaluation boundary.
  if (join.join_type != JoinType::MARK ||
      !protected_marks.contains(join.mark_index) ||
      join.domain_columns.size() != 1 || join.mark_types.size() != 1 ||
      !HasSingleEqualityJoinCondition(join)) {
    return nullptr;
  }
  auto& key = *join.domain_columns[0];
  if (key.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      downCast<BoundColumnRefExpression>(key).Depth() != 0 ||
      key.GetReturnType().IsNested() ||
      !StringType::GetCollation(key.GetReturnType()).empty() ||
      EqualColumnsCanDiffer(key.GetReturnType())) {
    return nullptr;
  }
  return key;
}

// A MARK adds a boolean to the probe but leaves its rows and key values intact.
static bool CanShareMarkDomain(const LogicalDependentJoin& upper,
                               const std::set<TableIndex>& protected_marks) {
  if (upper.children[0]->type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    return false;
  }
  auto upper_key = GetProtectedExistenceKey(upper, protected_marks);
  auto lower_key = GetProtectedExistenceKey(
    downCast<LogicalDependentJoin>(*upper.children[0]), protected_marks);
  return upper_key && lower_key && upper_key->Equals(*lower_key) &&
         upper_key->GetReturnType().EqualsIncludingCollation(
           lower_key->GetReturnType());
}

static bool ComparesSubquery(const LogicalFilter& filter,
                             const LogicalDependentJoin& join) {
  SubqueryValue::table_set_t subquery;
  for (auto& column : join.children[1]->GetColumnBindings()) {
    subquery.insert(column.table_index);
  }
  return absl::c_any_of(
    filter.expressions, [&](const std::unique_ptr<Expression>& condition) {
      bool reads_subquery = false;
      ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
        *condition, [&](const BoundColumnRefExpression& column) {
          reads_subquery =
            reads_subquery || subquery.contains(column.Binding().table_index);
        });
      return reads_subquery &&
             SubqueryValue::ReadsSeveralTables(*condition, subquery) &&
             (!join.reads_unkeyed_columns || !condition->CanThrow());
    });
}

DependentJoinCTERewriter::RewriteResult
DependentJoinCTERewriter::RewriteDependentJoins(
  std::unique_ptr<LogicalOperator>& plan,
  const std::unique_ptr<LogicalOperator>& rewrite_root,
  NullRejection filter_above, const conditions_t& throwing_conditions,
  bool preserve_evidence_side) {
  StackDepth::Check();
  binder.context.InterruptCheck();
  RewriteResult result;
  bool preserve_nested_evidence_side = false;
  bool has_non_subquery_selection = false;
  bool share_mark_domain = false;
  bool can_throw_above = false;
  bool conditions_stay_above = false;
  optional_ptr<LogicalMaterializedCTE> input_domain;
  if (plan->type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& join = downCast<LogicalDependentJoin>(*plan);
    can_throw_above = ConditionsCross(throwing_conditions, join);
    conditions_stay_above = !throwing_conditions.empty();
    share_mark_domain =
      eliminate_domains && CanShareMarkDomain(join, preserve_marker_indexes);
    preserve_nested_evidence_side =
      HasEvidenceSide(join.join_type) &&
      NestedJoinUsesAdditionalCorrelation(*join.children[0],
                                          join.domain_columns, {});
    has_non_subquery_selection = HasDomainSelection(
      *join.children[0], marker_indexes, true, join.domain_columns);
  }
  const auto conditions_below =
    ThrowingConditionsBelow(throwing_conditions, *plan);
  for (idx_t child_idx = 0; child_idx < plan->children.size(); child_idx++) {
    auto& child = plan->children[child_idx];
    auto old_child_bindings =
      ColumnBindingRewrite::CaptureChildBindings(*plan, child_idx);
    auto filter_above_child = NullRejection::NONE;
    bool compares_child = false;
    bool child_preserve_evidence_side = false;
    if (plan->type == LogicalOperatorType::LOGICAL_FILTER &&
        child->type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
      auto& filter = downCast<LogicalFilter>(*plan);
      auto& join = downCast<LogicalDependentJoin>(*child);
      filter_above_child = FilterNullRejectsRHS(filter, join);
      compares_child = filter_above_child == NullRejection::COMPARISON &&
                       ComparesSubquery(filter, join);
      child_preserve_evidence_side = FilterNegatesMarker(filter, join);
    }
    auto child_result =
      RewriteDependentJoins(child, rewrite_root, filter_above_child,
                            conditions_below, child_preserve_evidence_side);
    if (child_idx == 0 && share_mark_domain) {
      input_domain = child_result.mark_domain;
    }
    if (compares_child && child_result.selects_lookups) {
      downCast<LogicalFilter>(*plan).compares_lookup = true;
    }
    ColumnBindingRewrite::ApplyToChild(plan, child_idx,
                                       std::move(old_child_bindings),
                                       child_result.replacements);
    // Scope to the child's output boundary: operators above cannot see bindings
    // that no longer resolve into it
    result.replacements.Merge(child_result.replacements.ScopedToBoundary(
      plan->children[child_idx]->GetColumnBindings()));
  }
  if (plan->type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& join = downCast<LogicalDependentJoin>(*plan);
    if (join.join_type == JoinType::ANTI && FiltersByMark(join)) {
      preserve_evidence_side = true;
    } else if (join.join_type == JoinType::MARK &&
               preserve_marker_indexes.contains(join.mark_index)) {
      preserve_evidence_side = true;
      preserve_nested_evidence_side =
        preserve_nested_evidence_side || has_non_subquery_selection ||
        preserve_nested_marker_indexes.contains(join.mark_index);
    }
    auto materialized = MaterializeDomain(
      plan, rewrite_root, filter_above, can_throw_above, conditions_stay_above,
      preserve_evidence_side, preserve_nested_evidence_side, input_domain);
    result.mark_domain = materialized.mark_domain;
    result.selects_lookups = materialized.selects_lookups;
    for (auto& replacement : materialized.replacements.ScopedToBoundary(
           plan->GetColumnBindings())) {
      // a dedup-ref elimination edge can race an edge recorded by an enclosed
      // materialization for the same binding; the recorded edge already
      // resolves at this boundary, so keep it
      result.replacements.TryAdd(replacement);
    }
  }
  return result;
}

void DependentJoinCTERewriter::ConvertFilteredMarks(
  std::unique_ptr<LogicalOperator>& plan,
  const irs::containers::FlatHashMap<TableIndex, idx_t>& marker_reads) {
  StackDepth::Check();
  for (idx_t child_idx = 0; child_idx < plan->children.size(); child_idx++) {
    LogicalOperatorVisitor::RewriteChild(
      *plan, child_idx, [&](std::unique_ptr<LogicalOperator>& child) {
        ConvertFilteredMarks(child, marker_reads);
      });
  }
  if (plan->type != LogicalOperatorType::LOGICAL_FILTER ||
      plan->HasProjectionMap() || !IsMarkJoin(*plan->children[0])) {
    return;
  }
  auto& join = downCast<LogicalComparisonJoin>(*plan->children[0]);
  const auto mark_index = join.mark_index;
  if (preserve_marker_indexes.contains(mark_index)) {
    return;
  }
  const auto reads = marker_reads.find(mark_index);
  if (reads == marker_reads.end() || reads->second != 1) {
    return;
  }
  const bool never_null =
    absl::c_all_of(join.conditions, [](const JoinCondition& condition) {
      return condition.IsComparison() &&
             condition.GetComparisonType() ==
               ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    });
  auto& expressions = plan->expressions;
  for (idx_t expr_idx = 0; expr_idx < expressions.size(); expr_idx++) {
    auto& expr = *expressions[expr_idx];
    const bool negated =
      expr.GetExpressionType() == ExpressionType::OPERATOR_NOT;
    auto& marker = negated
                     ? *downCast<BoundOperatorExpression>(expr).GetChildren()[0]
                     : expr;
    if (!ExpressionIsMarkerRef(marker, mark_index)) {
      continue;
    }
    if (negated && !never_null) {
      return;
    }
    join.join_type = negated ? JoinType::ANTI : JoinType::SEMI;
    join.mark_types.clear();
    marker_indexes.erase(mark_index);
    expressions.erase(expressions.begin() + NumericCast<int64_t>(expr_idx));
    if (expressions.empty()) {
      plan = std::move(plan->children[0]);
    }
    return;
  }
}

void DependentJoinCTERewriter::Rewrite(Binder& binder,
                                       std::unique_ptr<LogicalOperator>& plan) {
  DependentJoinCTERewriter rewriter(binder);
  rewriter.Rewrite(plan);
}

void DependentJoinCTERewriter::Rewrite(std::unique_ptr<LogicalOperator>& plan) {
  CollectMarkerIndexes(*plan, marker_indexes);
  auto marker_bindings = CreateMarkerBindingMap(marker_indexes);
  std::set<TableIndex> simple_marker_indexes;
  CollectMarkerReferences(*plan, marker_bindings, preserve_marker_indexes,
                          simple_marker_indexes);
  CollectEligibleSimpleMarkerIndexes(*plan, simple_marker_indexes,
                                     preserve_nested_marker_indexes);
  preserve_marker_indexes.insert(preserve_nested_marker_indexes.begin(),
                                 preserve_nested_marker_indexes.end());
  bool filters_pushed;
  do {
    binder.context.InterruptCheck();
    filters_pushed = PushFiltersIntoDependentJoinInputs(plan);
  } while (filters_pushed);
  irs::containers::FlatHashMap<TableIndex, idx_t> marker_reads;
  CountMarkerReads(*plan, marker_reads);
  ConvertFilteredMarks(plan, marker_reads);
  RewriteDependentJoins(plan, plan);
  if (eliminate_domains) {
    auto domain_elimination_timer =
      QueryProfiler::Get(binder.context)
        .StartTimerInternal(DOMAIN_ELIMINATION_PROFILER_KEY);
    GeneratedDomainJoinEliminator eliminator(
      binder, plan, generated_dedup_cte_indexes, partial_dedup_cte_indexes,
      preserve_marker_indexes);
    eliminator.Rewrite();
  }
  if (!outer_rows_cte_indexes.empty()) {
    cte_definitions_t definitions;
    CollectDefinitions(*plan, definitions);
    FindJoinsThatLookUpRows(*plan, outer_rows_cte_indexes, definitions);
  }
}

}  // namespace duckdb
