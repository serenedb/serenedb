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

#include "iresearch/optimizer/build_probe_side_optimizer.hpp"

#include <absl/algorithm/container.h>

#include <bit>

#include "iresearch/common/enums/join_type.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/execution/operator/join/join_filter_pushdown.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/optimizer/cte_inlining.hpp"
#include "iresearch/optimizer/join_filter_pushdown_optimizer.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/optimizer/subquery_join_optimizer.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_comparison_join.hpp"
#include "iresearch/planner/operator/logical_cross_product.hpp"
#include "iresearch/planner/operator/logical_cte.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct JoinFilterBuildSideHeuristics {
  static constexpr idx_t MIN_FILTER_TARGET_CARDINALITY = 1000000;
  static constexpr idx_t MAX_BUILD_TO_TARGET_RATIO = 64;
  static constexpr idx_t SEMI_JOIN_FILTER_TARGET_RATIO = 3;
  static constexpr idx_t MAX_ANTI_JOIN_BUILD_CARDINALITY = 65536;
  static constexpr idx_t MIN_GROUPED_ROWS_PER_FILTERED_ROW = 2;
  static constexpr idx_t MIN_GROUPED_ROWS_PER_ROW = 8;
  static constexpr idx_t MIN_SCANNED_ROWS_PER_KEPT_ROW = 8;
};

static void GetRowidBindings(LogicalOperator& op,
                             std::vector<ColumnBinding>& bindings) {
  if (op.type == LogicalOperatorType::LOGICAL_GET) {
    auto& get = downCast<LogicalGet>(op);
    auto get_bindings = get.GetColumnBindings();
    auto& column_ids = get.GetColumnIds();
    bool has_row_id = false;
    for (auto& col_id : column_ids) {
      if (col_id.IsRowIdColumn()) {
        has_row_id = true;
        break;
      }
    }
    if (has_row_id) {
      for (auto& binding : get_bindings) {
        bindings.push_back(binding);
      }
    }
  }
  for (auto& child : op.children) {
    GetRowidBindings(*child, bindings);
  }
}

BuildProbeSideOptimizer::BuildProbeSideOptimizer(ClientContext& context,
                                                 LogicalOperator& op)
  : context(context) {
  std::vector<ColumnBinding> updating_columns, current_op_bindings;
  auto bindings = op.GetColumnBindings();
  std::vector<ColumnBinding> row_id_bindings;
  // If any column bindings are a row_id, there is a good chance the statement
  // is an insert/delete/update statement. As an initialization step, we travers
  // the plan and find which bindings are row_id bindings. When we eventually do
  // our build side probe side optimizations, if we get to a join where the left
  // and right cardinalities are the same, we prefer to have the child with the
  // rowid bindings in the probe side.
  GetRowidBindings(op, preferred_on_probe_side);
  op.ResolveOperatorTypes();
}

static void FlipChildren(LogicalOperator& op) {
  std::swap(op.children[0], op.children[1]);
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      join.join_type = InverseJoinType(join.join_type);
      for (idx_t i = 0; i < join.conditions.size(); i++) {
        auto& cond = join.conditions[i];
        if (cond.IsComparison()) {
          auto left_expr = cond.RightReference()->Copy();
          auto right_expr = cond.LeftReference()->Copy();
          auto flipped_comparison =
            FlipComparisonExpression(cond.GetComparisonType());

          join.conditions[i] = JoinCondition(
            std::move(left_expr), std::move(right_expr), flipped_comparison);
        }
      }
      std::swap(join.left_projection_map, join.right_projection_map);
      return;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      auto& join = downCast<LogicalAnyJoin>(op);
      join.join_type = InverseJoinType(join.join_type);
      std::swap(join.left_projection_map, join.right_projection_map);
      return;
    }
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
      // don't need to do anything here
      return;
    }
    default:
      throw InternalException(
        "Flipping children, but children were not flipped");
  }
}

static inline idx_t ComputeOverlappingBindings(
  const std::vector<ColumnBinding>& haystack,
  const std::vector<ColumnBinding>& needles) {
  idx_t result = 0;
  for (auto& needle : needles) {
    if (absl::c_linear_search(haystack, needle)) {
      result++;
    }
  }
  return result;
}

static bool IsEqualComparison(ExpressionType comparison) {
  return comparison == ExpressionType::COMPARE_EQUAL;
}

static idx_t MaxDynamicFilterTargetCardinality(
  LogicalComparisonJoin& join, const idx_t probe_idx,
  bool (*uses_comparison)(ExpressionType) = IsEqualComparison) {
  std::vector<JoinFilterPushdownColumn> columns;
  columns.reserve(join.conditions.size());
  for (auto& cond : join.conditions) {
    if (!cond.IsComparison() || !uses_comparison(cond.GetComparisonType())) {
      continue;
    }
    JoinFilterPushdownColumn column;
    column.comparison = probe_idx == 0
                          ? cond.GetComparisonType()
                          : FlipComparisonExpression(cond.GetComparisonType());
    if (JoinFilterPushdownUtil::PushdownJoinFilterExpression(
          probe_idx == 0 ? cond.GetLHS() : cond.GetRHS(), column)) {
      columns.push_back(std::move(column));
    }
  }
  const auto targets = JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
    *join.children[probe_idx], columns, EqualityPropagation::ENABLED);

  // Dynamic filters are applied at the scan target found here. Estimate the
  // work that the filter can avoid at that point, even if later filters reduce
  // the cardinality at the join.
  idx_t result = 0;
  for (auto& target : targets) {
    auto& get = target.get;
    result =
      std::max(result, get.has_estimated_cardinality ? get.estimated_cardinality
                                                     : idx_t(0));
  }
  return result;
}

static double DynamicFilterBuildBonus(
  LogicalComparisonJoin& join, const idx_t probe_idx, const idx_t build_idx,
  const idx_t build_cardinality,
  reference_map_t<const LogicalOperator, bool>& filtering) {
  if (!JoinFilterPushdownOptimizer::IsFiltering(*join.children[build_idx],
                                                filtering)) {
    return 1;
  }

  const auto max_target_cardinality =
    MaxDynamicFilterTargetCardinality(join, probe_idx);
  if (max_target_cardinality <
      JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY) {
    return 1;
  }
  if (build_cardinality > 0 &&
      build_cardinality >
        max_target_cardinality /
          JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO) {
    return 1;
  }
  return static_cast<double>(max_target_cardinality) /
         static_cast<double>(std::max<idx_t>(build_cardinality, 1));
}

bool BuildProbeSideOptimizer::ComparesRepeatedKeys(
  LogicalComparisonJoin& join) const {
  return absl::c_any_of(
           join.conditions,
           [](const JoinCondition& cond) { return !cond.IsEquality(); }) &&
         !CTEInlining::EndsInAggregate(*join.children[1]) &&
         SubqueryJoinOptimizer::RepeatsKeys(context, join);
}

static idx_t EstimateGroupedRows(const LogicalOperator& groups,
                                 ClientContext& context) {
  idx_t result = 0;
  std::reference_wrapper<const LogicalOperator> op = groups;
  while (auto source = SubqueryJoinOptimizer::RowSource(op)) {
    if (op.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      result = std::max(result, source->EstimateCardinality(context));
    }
    op = *source;
  }
  return result;
}

static bool GroupsCorrelatedRows(const LogicalOperator& groups) {
  std::reference_wrapper<const LogicalOperator> op = groups;
  while (op.get().type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    const auto source = SubqueryJoinOptimizer::RowSource(op);
    if (!source) {
      return false;
    }
    op = *source;
  }
  return downCast<LogicalAggregate>(op.get()).grouping_sets.empty();
}

static idx_t MaxScannedRows(LogicalOperator& op, ClientContext& context) {
  idx_t result = op.type == LogicalOperatorType::LOGICAL_GET
                   ? op.EstimateCardinality(context)
                   : 0;
  for (auto& child : op.children) {
    result = std::max(result, MaxScannedRows(*child, context));
  }
  return result;
}

bool BuildProbeSideOptimizer::FiltersGroups(LogicalComparisonJoin& join,
                                            const idx_t side) {
  auto& outer = *join.children[side];
  auto& groups = *join.children[1 - side];
  auto join_type = join.join_type;
  auto flipped_type = InverseJoinType(join.join_type);
  if (side == 1) {
    std::swap(join_type, flipped_type);
  }
  if (!active_recursive_cte_indexes.empty() ||
      (flipped_type != JoinType::RIGHT_ANTI &&
       !JoinFilterPushdownUtil::JoinTypeIsSupported(flipped_type)) ||
      JoinFilterPushdownOptimizer::JoinsRowsWithTheirKeys(join,
                                                          cte_definitions)) {
    return false;
  }
  const auto bounded_rows = MaxDynamicFilterTargetCardinality(
    join, 1 - side, JoinFilterPushdownUtil::IsRangeComparison);
  const auto filtered_rows = std::max(
    bounded_rows,
    MaxDynamicFilterTargetCardinality(join, 1 - side, IsEqualityComparison));
  const auto grouped_rows =
    std::min(filtered_rows, EstimateGroupedRows(groups, context));
  const auto outer_grouped_rows = EstimateGroupedRows(outer, context);
  if (grouped_rows == 0 ||
      (JoinFilterPushdownUtil::JoinTypeIsSupported(join_type) &&
       JoinFilterPushdownOptimizer::IsFiltering(groups, filtering) &&
       std::min(outer_grouped_rows, MaxDynamicFilterTargetCardinality(
                                      join, side)) >= grouped_rows)) {
    return false;
  }
  const auto rows = outer.EstimateCardinality(context);
  const auto outer_is_small = [&](idx_t min_grouped_rows_per_row) {
    return GetBuildSize(outer.types, rows) <=
           GetBuildSize(groups.types, grouped_rows / min_grouped_rows_per_row);
  };
  const bool keeps_few_rows =
    outer_grouped_rows == 0 &&
    rows <= MaxScannedRows(outer, context) /
              JoinFilterBuildSideHeuristics::MIN_SCANNED_ROWS_PER_KEPT_ROW;
  const bool is_filtering =
    bounded_rows > 0 || keeps_few_rows ||
    JoinFilterPushdownOptimizer::IsFiltering(outer, filtering);
  const auto min_grouped_rows_per_row =
    is_filtering
      ? JoinFilterBuildSideHeuristics::MIN_GROUPED_ROWS_PER_FILTERED_ROW
      : JoinFilterBuildSideHeuristics::MIN_GROUPED_ROWS_PER_ROW;
  if (SubqueryJoinOptimizer::HoldsFewKeys(context, join, side)) {
    return outer_is_small(min_grouped_rows_per_row);
  }
  if (!GroupsCorrelatedRows(groups)) {
    return is_filtering &&
           outer_is_small(
             JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO);
  }
  return outer_is_small(
    is_filtering ? min_grouped_rows_per_row
                 : JoinFilterBuildSideHeuristics::MAX_BUILD_TO_TARGET_RATIO);
}

BuildSize BuildProbeSideOptimizer::GetBuildSizes(const LogicalOperator& op,
                                                 const idx_t lhs_cardinality,
                                                 const idx_t rhs_cardinality) {
  BuildSize ret;
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      ret.left_side = GetBuildSize(op.children[0]->types, lhs_cardinality);
      ret.right_side = GetBuildSize(op.children[1]->types, rhs_cardinality);
      return ret;
    }
    default:
      break;
  }
  return ret;
}

double BuildProbeSideOptimizer::GetBuildSize(std::vector<LogicalType> types,
                                             const idx_t cardinality) {
  // Row width in the hash table
  types.push_back(LogicalType::HASH);
  auto tuple_layout = TupleDataLayout();
  tuple_layout.Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  auto row_width = tuple_layout.GetRowWidth();

  for (const auto& type : types) {
    TypeVisitor::VisitReplace(type, [&](const LogicalType& visited_type) {
      // Penalty for variable-size types (we don't have statistics here yet)
      switch (visited_type.InternalType()) {
        case PhysicalType::VARCHAR:
          row_width += 8;
          break;
        case PhysicalType::LIST:
        case PhysicalType::ARRAY:
          row_width += 32;
          break;
        default:
          break;
      }

      // Penalty for number of (recursive) columns
      row_width += COLUMN_COUNT_PENALTY;

      return visited_type;
    });
  }

  // There is also a cost of std::bit_ceil(count * 2) * sizeof(ht_entry_t) per
  // tuple in the hash table This is a not a smooth cost function, so instead we
  // do the average, which is ~3 * sizeof(ht_entry_t)
  row_width += 3 * sizeof(ht_entry_t);

  return std::max<double>(
    sizeof(ht_entry_t),
    static_cast<double>(row_width) * static_cast<double>(cardinality));
}

bool BuildProbeSideOptimizer::ChildHasJoins(LogicalOperator& op) {
  std::reference_wrapper<LogicalOperator> current = op;
  while (!current.get().children.empty()) {
    switch (current.get().type) {
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      case LogicalOperatorType::LOGICAL_ASOF_JOIN:
      case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
        return true;
      default:
        current = *current.get().children[0];
    }
  }
  return false;
}

bool BuildProbeSideOptimizer::TryFlipJoinChildren(LogicalOperator& op) {
  auto recursive_preference = GetRecursiveProbeSidePreference(op);
  if (recursive_preference != RecursiveProbeSidePreference::NONE) {
    if (recursive_preference == RecursiveProbeSidePreference::SWAP) {
      FlipChildren(op);
      return true;
    }
    return false;
  }

  auto& left_child = *op.children[0];
  auto& right_child = *op.children[1];
  const bool keeps_left_rows =
    op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
    (downCast<LogicalComparisonJoin>(op).join_type == JoinType::SEMI ||
     downCast<LogicalComparisonJoin>(op).join_type == JoinType::ANTI);
  const auto lhs_cardinality = left_child.has_estimated_cardinality
                                 ? left_child.estimated_cardinality
                                 : left_child.EstimateCardinality(context);
  const auto rhs_cardinality = right_child.has_estimated_cardinality
                                 ? right_child.estimated_cardinality
                                 : right_child.EstimateCardinality(context);

  auto build_sizes = GetBuildSizes(op, lhs_cardinality, rhs_cardinality);
  auto& left_side_build_cost = build_sizes.left_side;
  auto& right_side_build_cost = build_sizes.right_side;

  bool swap = false;

  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    if (JoinFilterPushdownUtil::JoinTypeIsSupported(join.join_type)) {
      right_side_build_cost /=
        DynamicFilterBuildBonus(join, 0, 1, rhs_cardinality, filtering);
    }
    if (HasInverseJoinType(join.join_type) &&
        JoinFilterPushdownUtil::JoinTypeIsSupported(
          InverseJoinType(join.join_type))) {
      left_side_build_cost /=
        DynamicFilterBuildBonus(join, 1, 0, lhs_cardinality, filtering);
    }
    if (join.join_type == JoinType::ANTI &&
        active_recursive_cte_indexes.empty() &&
        lhs_cardinality <=
          JoinFilterBuildSideHeuristics::MAX_ANTI_JOIN_BUILD_CARDINALITY &&
        SubqueryJoinOptimizer::HasUniqueKeys(join)) {
      left_side_build_cost /=
        DynamicFilterBuildBonus(join, 1, 0, lhs_cardinality, filtering);
    }
    if (join.join_type == JoinType::SEMI &&
        JoinFilterPushdownOptimizer::IsFiltering(*join.children[0],
                                                 filtering)) {
      // SEMI joins often have a filtered domain on the LHS and a larger RHS
      // with residual filters. If flipping lets that domain generate a runtime
      // filter for a much larger RHS scan, prefer the domain build side.
      auto right_filter_target = MaxDynamicFilterTargetCardinality(join, 1);
      if (right_filter_target >=
            JoinFilterBuildSideHeuristics::MIN_FILTER_TARGET_CARDINALITY &&
          right_filter_target /
              JoinFilterBuildSideHeuristics::SEMI_JOIN_FILTER_TARGET_RATIO >
            lhs_cardinality &&
          right_filter_target /
              JoinFilterBuildSideHeuristics::SEMI_JOIN_FILTER_TARGET_RATIO >
            rhs_cardinality) {
        swap = true;
      }
    }
  }

  // if the right child is a table scan, and the left child has joins, we should
  // prefer the left child to be the build side. Since the tuples of the left
  // side will already have been built on/be in flight, it will be faster to
  // build on them again.
  if (!ChildHasJoins(*op.children[1]) && ChildHasJoins(*op.children[0])) {
    right_side_build_cost *= (1 + PREFER_RIGHT_DEEP_PENALTY);
  }

  // RHS is build side.
  // if right_side metric is larger than left_side metric, then right_side is
  // more costly to build on than the lhs. So we swap
  if (right_side_build_cost > left_side_build_cost) {
    swap = true;
  }
  if (swap && keeps_left_rows &&
      (JoinFilterPushdownOptimizer::JoinsRowsWithTheirKeys(
         downCast<LogicalComparisonJoin>(op), cte_definitions) ||
       ComparesRepeatedKeys(downCast<LogicalComparisonJoin>(op)))) {
    swap = false;
  }
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
      FiltersGroups(downCast<LogicalComparisonJoin>(op), swap)) {
    swap = !swap;
  }

  // swap for preferred on probe side
  if (rhs_cardinality == lhs_cardinality && !preferred_on_probe_side.empty()) {
    // inspect final bindings, we prefer them on the probe side
    auto bindings_left = left_child.GetColumnBindings();
    auto bindings_right = right_child.GetColumnBindings();
    auto bindings_in_left =
      ComputeOverlappingBindings(bindings_left, preferred_on_probe_side);
    auto bindings_in_right =
      ComputeOverlappingBindings(bindings_right, preferred_on_probe_side);
    // (if the sides are planning to be swapped AND
    // if more projected bindings are in the left (meaning right/build side
    // after the swap) then swap them back. The projected bindings stay in the
    // left/probe side.) OR (if the sides are planning not to be swapped AND if
    // more projected bindings are in the right (meaning right/build) then swap
    // them. The projected bindings are swapped to the left/probe side.)
    if ((swap && bindings_in_left > bindings_in_right) ||
        (!swap && bindings_in_right > bindings_in_left)) {
      swap = !swap;
    }
  }

  if (swap) {
    FlipChildren(op);
  }
  return swap;
}

bool BuildProbeSideOptimizer::ContainsActiveRecursiveReference(
  const LogicalOperator& op) const {
  if (active_recursive_cte_indexes.empty()) {
    return false;
  }
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& cte_ref = downCast<LogicalCTERef>(op);
    for (auto& active_cte_index : active_recursive_cte_indexes) {
      if (cte_ref.cte_index == active_cte_index) {
        return true;
      }
    }
  }
  for (auto& child : op.children) {
    if (ContainsActiveRecursiveReference(*child)) {
      return true;
    }
  }
  return false;
}

RecursiveProbeSidePreference
BuildProbeSideOptimizer::GetRecursiveProbeSidePreference(
  const LogicalOperator& op) const {
  if (active_recursive_cte_indexes.empty() ||
      op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return RecursiveProbeSidePreference::NONE;
  }

  auto& join = downCast<LogicalComparisonJoin>(op);
  idx_t has_range = 0;
  bool prefer_range_joins = Settings::Get<PreferRangeJoinsSetting>(context);
  if (!join.HasEquality(has_range) || prefer_range_joins) {
    return RecursiveProbeSidePreference::NONE;
  }

  auto left_depends_on_recursive_cte =
    ContainsActiveRecursiveReference(*op.children[0]);
  auto right_depends_on_recursive_cte =
    ContainsActiveRecursiveReference(*op.children[1]);
  if (left_depends_on_recursive_cte == right_depends_on_recursive_cte) {
    return RecursiveProbeSidePreference::NONE;
  }

  if (left_depends_on_recursive_cte && !PropagatesBuildSide(join.join_type)) {
    return RecursiveProbeSidePreference::KEEP;
  }

  if (!HasInverseJoinType(join.join_type)) {
    return RecursiveProbeSidePreference::NONE;
  }

  if (right_depends_on_recursive_cte &&
      !PropagatesBuildSide(InverseJoinType(join.join_type))) {
    return RecursiveProbeSidePreference::SWAP;
  }

  return RecursiveProbeSidePreference::NONE;
}

static optional_ptr<LogicalOperator> FindCorrelatedDomainAttachment(
  LogicalCTE& cte) {
  if (cte.correlated_columns.empty()) {
    return nullptr;
  }

  auto correlated_column_count = cte.correlated_columns.size();
  auto anchor_bindings = cte.children[0]->GetColumnBindings();
  if (anchor_bindings.size() != cte.column_count ||
      anchor_bindings.size() < correlated_column_count) {
    return nullptr;
  }

  std::vector<ColumnBinding> correlated_bindings(
    anchor_bindings.end() -
      NumericCast<std::vector<ColumnBinding>::difference_type>(
        correlated_column_count),
    anchor_bindings.end());
  auto current = cte.children[0].get();
  while (current->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(*current);
    for (auto& binding : correlated_bindings) {
      if (binding.table_index != projection.table_index ||
          binding.column_index.GetIndexUnsafe() >=
            projection.expressions.size()) {
        return nullptr;
      }
      auto& expression = projection.GetExpression(binding);
      if (expression.GetExpressionClass() !=
          ExpressionClass::BOUND_COLUMN_REF) {
        return nullptr;
      }
      auto& column_ref = downCast<BoundColumnRefExpression>(expression);
      if (column_ref.Depth() != 0) {
        return nullptr;
      }
      binding = column_ref.Binding();
    }
    if (projection.children.size() != 1) {
      return nullptr;
    }
    current = projection.children[0].get();
  }

  if (current->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
    return nullptr;
  }
  auto domain_bindings = current->children[1]->GetColumnBindings();
  if (domain_bindings != correlated_bindings) {
    return nullptr;
  }
  return current;
}

void BuildProbeSideOptimizer::VisitOperator(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    auto& cte = downCast<LogicalCTE>(op);
    auto domain_attachment = FindCorrelatedDomainAttachment(cte);
    if (domain_attachment) {
      // FlattenDependentJoins appends the correlation domain to the recursive
      // anchor. Optimize both inputs while preserving the orientation of this
      // generated attachment.
      VisitOperatorChildren(*domain_attachment);
    } else {
      VisitOperator(*op.children[0]);
    }
    active_recursive_cte_indexes.push_back(cte.table_index);
    VisitOperator(*op.children[1]);
    active_recursive_cte_indexes.pop_back();
    return;
  }
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    cte_definitions.emplace(downCast<LogicalCTE>(op).table_index,
                            op.children[0].get());
  }

  VisitOperatorChildren(op);

  // then the currentoperator
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      switch (join.join_type) {
        case JoinType::SEMI:
        case JoinType::ANTI: {
          // if the conditions have no equality, do not flip the children.
          // There is no physical join operator (yet) that can do an inequality
          // right_semi/anti join.
          idx_t has_range = 0;
          bool prefer_range_joins =
            Settings::Get<PreferRangeJoinsSetting>(context);
          if (op.type == LogicalOperatorType::LOGICAL_ANY_JOIN ||
              (downCast<LogicalComparisonJoin>(op).HasEquality(has_range) &&
               !prefer_range_joins)) {
            TryFlipJoinChildren(join);
          }
          break;
        }
        default:
          if (HasInverseJoinType(join.join_type)) {
            TryFlipJoinChildren(op);
          }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN: {
      auto& join = downCast<LogicalJoin>(op);
      // We do not yet support the RIGHT_SEMI or RIGHT_ANTI join types for
      // these, so don't try to flip
      switch (join.join_type) {
        case JoinType::SEMI:
        case JoinType::ANTI:
          break;  // RIGHT_SEMI/RIGHT_ANTI not supported yet for ANY/ASOF
        default:
          if (!HasInverseJoinType(join.join_type)) {
            break;
          }
          // We cannot flip projection maps are set (YET), but not flipping is
          // worse than just clearing them They will be set in the 2nd round of
          // ColumnLifetimeAnalyzer
          join.left_projection_map.clear();
          join.right_projection_map.clear();
          TryFlipJoinChildren(op);
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
      TryFlipJoinChildren(op);
      break;
    }
    default:
      break;
  }
}

}  // namespace duckdb
