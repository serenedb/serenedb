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

#include "server/optimizer/build_probe_side.hpp"

#include <absl/algorithm/container.h>

#include <bit>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/ht_entry.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/join_filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/cte.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/unique_keys.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

struct JoinFilterBuildSideHeuristics {
  static constexpr idx_t MIN_FILTER_TARGET_CARDINALITY = 1000000;
  static constexpr idx_t MAX_BUILD_TO_TARGET_RATIO = 64;
  static constexpr idx_t SEMI_JOIN_FILTER_TARGET_RATIO = 3;
  static constexpr idx_t RANGE_FILTER_TARGET_RATIO = 8;
};

static bool IsEqual(const ExpressionType comparison) {
  return comparison == ExpressionType::COMPARE_EQUAL;
}

static void GetRowidBindings(LogicalOperator& plan,
                             std::vector<ColumnBinding>& bindings) {
  LogicalOperatorVisitor::EnumerateOperators(plan, [&](LogicalOperator& op) {
    if (op.type == LogicalOperatorType::LOGICAL_GET &&
        absl::c_any_of(
          downCast<LogicalGet>(op).GetColumnIds(),
          [](const auto& column) { return column.IsRowIdColumn(); })) {
      bindings.append_range(op.GetColumnBindings());
    }
  });
}

BuildProbeSideOptimizer::BuildProbeSideOptimizer(ClientContext& context,
                                                 LogicalOperator& op)
  : context(context) {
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
      for (auto& cond : join.conditions) {
        if (cond.IsComparison()) {
          auto left_expr = cond.RightReference()->Copy();
          auto right_expr = cond.LeftReference()->Copy();
          auto flipped_comparison =
            FlipComparisonExpression(cond.GetComparisonType());

          cond = JoinCondition(std::move(left_expr), std::move(right_expr),
                               flipped_comparison);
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Flipping children, but children were not flipped"));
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

static std::vector<PushdownFilterTarget> FindDynamicFilterTargets(
  LogicalComparisonJoin& join, const idx_t probe_idx,
  bool (*filters)(ExpressionType)) {
  std::vector<JoinFilterPushdownColumn> columns;
  columns.reserve(join.conditions.size());
  for (idx_t i = 0; i < join.conditions.size(); i++) {
    auto& cond = join.conditions[i];
    if (!cond.IsComparison() || !filters(cond.GetComparisonType())) {
      continue;
    }
    JoinFilterPushdownColumn column;
    column.join_filter_idx = i;
    column.comparison = probe_idx == 0
                          ? cond.GetComparisonType()
                          : FlipComparisonExpression(cond.GetComparisonType());
    if (JoinFilterPushdownUtil::PushdownJoinFilterExpression(
          probe_idx == 0 ? cond.GetLHS() : cond.GetRHS(), column)) {
      columns.push_back(std::move(column));
    }
  }
  return JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
    *join.children[probe_idx], columns, EqualityPropagation::ENABLED);
}

static idx_t MaxDynamicFilterTargetCardinality(LogicalComparisonJoin& join,
                                               const idx_t probe_idx) {
  // Dynamic filters are applied at the scan target found here. Estimate the
  // work that the filter can avoid at that point, even if later filters reduce
  // the cardinality at the join.
  idx_t result = 0;
  for (auto& target : FindDynamicFilterTargets(join, probe_idx, IsEqual)) {
    auto& get = target.get;
    result =
      std::max(result, get.has_estimated_cardinality ? get.estimated_cardinality
                                                     : idx_t(0));
  }
  return result;
}

static double ShareWithinKnownBounds(ClientContext& context,
                                     LogicalComparisonJoin& join,
                                     LogicalGet& scan,
                                     const JoinFilterPushdownColumn& column) {
  auto& outer_rows = *join.children[0];
  const auto& compared = join.conditions[column.join_filter_idx].GetLHS();
  if (compared.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      SourceOfRows(outer_rows).type != LogicalOperatorType::LOGICAL_GET) {
    return 1;
  }
  const auto sources = JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
    outer_rows, downCast<BoundColumnRefExpression>(compared).Binding());
  if (sources.size() != 1) {
    return 1;
  }
  const auto get_statistics = [&](LogicalGet& get,
                                  const ColumnBinding binding) {
    return RelationStatisticsHelper::GetColumnStatistics(
      get, context, get.GetColumnIndex(binding));
  };
  const auto scanned = get_statistics(scan, column.probe_column_index);
  const auto outer =
    get_statistics(sources[0].get, sources[0].columns[0].probe_column_index);
  if (!scanned || !outer) {
    return 1;
  }
  return StatisticsPropagator::MatchingShareOfRange(*scanned, *outer,
                                                    column.comparison);
}

static double DynamicFilterBuildBonus(
  LogicalComparisonJoin& join, const idx_t probe_idx, const idx_t build_idx,
  const idx_t build_cardinality,
  reference_memo_t<const LogicalOperator, bool>& filtering) {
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
  types.emplace_back(LogicalType::HASH);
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

bool BuildProbeSideOptimizer::HasFewOuterRows(
  const LogicalComparisonJoin& subquery_join) const {
  return subquery_join.children[0]->EstimateCardinality(context) <=
         subquery_join.children[1]->EstimateCardinality(context) /
           MIN_SUBQUERY_ROWS_PER_OUTER_ROW;
}

bool BuildProbeSideOptimizer::IsWorthBuildingOnOuterRows(
  LogicalComparisonJoin& subquery_join) {
  return HasFewOuterRows(subquery_join) &&
         SourceOfRows(*subquery_join.children[1]).type !=
           LogicalOperatorType::LOGICAL_WINDOW &&
         MatchesAtMostOneRow(subquery_join);
}

RangeOfLargeScan BuildProbeSideOptimizer::FindRangeOfLargeScan(
  LogicalComparisonJoin& join, const idx_t outer_rows,
  const idx_t searched_rows) {
  auto result = RangeOfLargeScan::NONE;
  if ((join.join_type != JoinType::SEMI && join.join_type != JoinType::ANTI) ||
      join.looks_up_outer_rows ||
      !JoinFilterPushdownOptimizer::IsFiltering(*join.children[0], filtering)) {
    return result;
  }
  for (const auto& [scan, columns] : FindDynamicFilterTargets(
         join, 1, JoinFilterPushdownUtil::IsRangeComparison)) {
    if (!scan.has_estimated_cardinality ||
        scan.estimated_cardinality /
            JoinFilterBuildSideHeuristics::RANGE_FILTER_TARGET_RATIO <
          std::max({outer_rows, searched_rows, idx_t{1}})) {
      continue;
    }
    double share = 1;
    for (const auto& column : columns) {
      share =
        std::min(share, ShareWithinKnownBounds(context, join, scan, column));
    }
    if (share * static_cast<double>(scan.estimated_cardinality) >=
        static_cast<double>(outer_rows)) {
      return RangeOfLargeScan::DYNAMIC;
    }
    result = RangeOfLargeScan::KNOWN;
  }
  return result;
}

bool BuildProbeSideOptimizer::CanFlip(const LogicalComparisonJoin& join) {
  if (join.looks_up_outer_rows) {
    return false;
  }
  if (!join.selects_outer_rows) {
    return true;
  }
  auto& subquery = *join.children[1];
  const bool has_known_size =
    SourceOfRows(subquery).type == LogicalOperatorType::LOGICAL_GET &&
    !JoinFilterPushdownOptimizer::IsFiltering(subquery, filtering);
  return has_known_size || HasFewOuterRows(join);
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
  bool bounds_large_scan = false;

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
    const auto range =
      FindRangeOfLargeScan(join, lhs_cardinality, rhs_cardinality);
    if (join.join_type == JoinType::SEMI && range != RangeOfLargeScan::KNOWN &&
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
    bounds_large_scan = range == RangeOfLargeScan::DYNAMIC;
    swap |= bounds_large_scan;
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

  if (swap && !bounds_large_scan &&
      op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    swap = CanFlip(downCast<LogicalComparisonJoin>(op));
  }
  if (swap) {
    FlipChildren(op);
  }
  return swap;
}

bool BuildProbeSideOptimizer::ContainsActiveRecursiveReference(
  const LogicalOperator& op) const {
  return !active_recursive_cte_indexes.empty() &&
         LogicalOperatorVisitor::AnyOperator(
           op, [&](const LogicalOperator& child) {
             return child.type == LogicalOperatorType::LOGICAL_CTE_REF &&
                    active_recursive_cte_indexes.contains(
                      downCast<LogicalCTERef>(child).cte_index);
           });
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
    active_recursive_cte_indexes.insert(cte.table_index);
    VisitOperator(*op.children[1]);
    active_recursive_cte_indexes.erase(cte.table_index);
    return;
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
        case JoinType::SINGLE:
          if (IsWorthBuildingOnOuterRows(join)) {
            join.join_type = JoinType::LEFT;
            TryFlipJoinChildren(join);
          }
          break;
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
      const bool left_is_one_row =
        SourceOfRows(*op.children[0]).ReturnsOneRow();
      if (left_is_one_row == SourceOfRows(*op.children[1]).ReturnsOneRow()) {
        TryFlipJoinChildren(op);
      } else if (left_is_one_row) {
        FlipChildren(op);
      }
      break;
    }
    default:
      break;
  }
}

}  // namespace duckdb
