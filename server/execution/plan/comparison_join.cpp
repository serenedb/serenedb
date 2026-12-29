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

#include "server/planner/operator/comparison_join.hpp"

#include <absl/algorithm/container.h>

#include <optional>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/aggregate/perfect_hash_aggregate.hpp"
#include "server/execution/cte/recursive.hpp"
#include "server/execution/filter/filter.hpp"
#include "server/execution/join/blockwise_nl_join.hpp"
#include "server/execution/join/cross_product.hpp"
#include "server/execution/join/hash_join.hpp"
#include "server/execution/join/ie_join.hpp"
#include "server/execution/join/join.hpp"
#include "server/execution/join/nested_loop_join.hpp"
#include "server/execution/join/piecewise_merge_join.hpp"
#include "server/execution/join/recursive_cte_key_join.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

static void RewriteJoinCondition(std::unique_ptr<Expression>& root_expr,
                                 idx_t offset) {
  ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
    root_expr,
    [&](BoundReferenceExpression& ref, std::unique_ptr<Expression>& expr) {
      ref.IndexMutable() += offset;
    });
}

static optional_ptr<PhysicalRecursiveCTEStateScan> FindDirectRecursiveStateScan(
  PhysicalOperator& op,
  const irs::containers::NodeHashMap<TableIndex, RecursiveCTEPlanningInfo>&
    recursive_cte_planning) {
  if (op.type != PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN) {
    return nullptr;
  }
  for (auto& entry : recursive_cte_planning) {
    for (auto& scan_ref : entry.second.state_scans) {
      if (&scan_ref.get() == &op) {
        return scan_ref.get();
      }
    }
  }
  return nullptr;
}

static optional_idx MatchRecursiveStateKey(
  ClientContext& context, const PhysicalRecursiveCTEStateScan& state_scan,
  const Expression& expression) {
  for (idx_t key_idx = 0; key_idx < state_scan.distinct_idx.size(); key_idx++) {
    const auto state_idx = state_scan.distinct_idx[key_idx];
    if (state_idx >= state_scan.GetTypes().size()) {
      return optional_idx();
    }
    const auto& key_type = state_scan.GetTypes()[state_idx];
    std::unique_ptr<Expression> key =
      std::make_unique<BoundReferenceExpression>(key_type, state_idx);
    ExpressionBinder::PushCollation(context, key, key_type,
                                    CollationType::EQUALITY_COLLATIONS);
    if (Expression::Equals(expression, *key)) {
      return key_type.IsNested() ? optional_idx() : key_idx;
    }
  }
  return optional_idx();
}

struct RecursiveStateInput {
  std::reference_wrapper<PhysicalRecursiveCTEStateScan> scan;
  std::vector<idx_t> columns;
  std::vector<std::unique_ptr<Expression>> filters;
};

template<typename Renumber>
static void RenumberColumns(std::unique_ptr<Expression>& expression,
                            Renumber&& renumber) {
  ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
    expression,
    [&](BoundReferenceExpression& ref, std::unique_ptr<Expression>&) {
      ref.IndexMutable() = renumber(ref.Index());
    });
}

static std::optional<RecursiveStateInput> FindRecursiveStateInput(
  PhysicalOperator& op,
  const irs::containers::NodeHashMap<TableIndex, RecursiveCTEPlanningInfo>&
    recursive_cte_planning) {
  if (op.type == PhysicalOperatorType::PROJECTION) {
    auto input =
      FindRecursiveStateInput(op.children[0].get(), recursive_cte_planning);
    if (!input) {
      return std::nullopt;
    }
    std::vector<idx_t> columns;
    for (auto& column : downCast<PhysicalProjection>(op).select_list) {
      if (column->GetExpressionClass() != ExpressionClass::BOUND_REF) {
        return std::nullopt;
      }
      columns.push_back(
        input->columns[downCast<BoundReferenceExpression>(*column).Index()]);
    }
    input->columns = std::move(columns);
    return input;
  }
  if (op.type == PhysicalOperatorType::FILTER) {
    auto input =
      FindRecursiveStateInput(op.children[0].get(), recursive_cte_planning);
    auto filter = downCast<PhysicalFilter>(op).expression->Copy();
    if (!input || filter->IsVolatile()) {
      return std::nullopt;
    }
    RenumberColumns(filter,
                    [&](idx_t column) { return input->columns[column]; });
    input->filters.push_back(std::move(filter));
    LogicalFilter::SplitPredicates(input->filters);
    return input;
  }
  auto scan = FindDirectRecursiveStateScan(op, recursive_cte_planning);
  if (!scan) {
    return std::nullopt;
  }
  RecursiveStateInput input{.scan = *scan};
  input.columns.resize(scan->GetTypes().size());
  absl::c_iota(input.columns, 0);
  return input;
}

static optional_idx FindColumnOfValue(const Expression& value) {
  if (value.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    return downCast<BoundReferenceExpression>(value).Index();
  }
  if (!BoundCastExpression::IsCast(value)) {
    return optional_idx();
  }
  auto& cast = downCast<BoundFunctionExpression>(value);
  return BoundCastExpression::CastIsInvertible(
           BoundCastExpression::SourceType(cast), cast.GetReturnType())
           ? FindColumnOfValue(BoundCastExpression::Child(cast))
           : optional_idx();
}

static bool AreRowsDistinct(const PhysicalOperator& op,
                            const std::vector<idx_t>& columns) {
  const auto covers = [&](idx_t group_count) {
    for (idx_t i = 0; i < group_count; i++) {
      if (!absl::c_linear_search(columns, i)) {
        return false;
      }
    }
    return true;
  };
  switch (op.type) {
    case PhysicalOperatorType::FILTER:
      return AreRowsDistinct(op.children[0].get(), columns);
    case PhysicalOperatorType::PROJECTION: {
      auto& select_list = downCast<PhysicalProjection>(op).select_list;
      std::vector<idx_t> child_columns;
      for (auto column : columns) {
        if (auto child = FindColumnOfValue(*select_list[column]);
            child.IsValid()) {
          child_columns.push_back(child.GetIndex());
        }
      }
      return AreRowsDistinct(op.children[0].get(), child_columns);
    }
    case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
      return covers(downCast<PhysicalPerfectHashAggregate>(op).groups.size());
    case PhysicalOperatorType::HASH_GROUP_BY: {
      auto& aggregate = downCast<PhysicalHashAggregate>(op);
      return aggregate.grouping_sets.size() == 1 &&
             covers(aggregate.grouped_aggregate_data.groups.size());
    }
    default:
      return false;
  }
}

static bool AreKeysDistinct(const PhysicalOperator& probe,
                            const std::vector<RecursiveCTEKeyProbe>& keys) {
  std::vector<idx_t> columns;
  for (auto& key : keys) {
    if (auto column = FindColumnOfValue(*key.value); column.IsValid()) {
      columns.push_back(column.GetIndex());
    }
  }
  return AreRowsDistinct(probe, columns);
}

static PhysicalOperator& PlanDistinctKeys(
  PhysicalPlanGenerator& generator, ClientContext& context,
  PhysicalOperator& probe, std::vector<RecursiveCTEKeyProbe>& keys) {
  std::vector<LogicalType> types;
  std::vector<std::unique_ptr<Expression>> values;
  std::vector<std::unique_ptr<Expression>> groups;
  for (auto& key : keys) {
    const auto& type = types.emplace_back(key.value->GetReturnType());
    values.push_back(std::move(key.value));
    key.value = std::make_unique<BoundReferenceExpression>(type, groups.size());
    groups.push_back(key.value->Copy());
  }
  auto& projection = generator.Make<PhysicalProjection>(
    types, std::move(values), probe.estimated_cardinality);
  projection.children.push_back(probe);
  auto& distinct = generator.Make<PhysicalHashAggregate>(
    context, types, std::vector<std::unique_ptr<Expression>>(),
    std::move(groups), probe.estimated_cardinality);
  distinct.children.push_back(projection);
  return distinct;
}

static std::optional<JoinType> GetRecursiveProbeJoinType(JoinType join_type,
                                                         bool state_on_left) {
  if (state_on_left && HasInverseJoinType(join_type)) {
    join_type = InverseJoinType(join_type);
  } else if (state_on_left) {
    return std::nullopt;
  }
  switch (join_type) {
    case JoinType::INNER:
    case JoinType::LEFT:
    case JoinType::SINGLE:
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::RIGHT_SEMI:
      return join_type;
    default:
      return std::nullopt;
  }
}

static optional_ptr<RecursiveCTEKeyProbe> FindNotNullKey(
  const PhysicalRecursiveCTEStateScan& state_scan,
  std::vector<RecursiveCTEKeyProbe>& keys, const Expression& filter) {
  if (filter.GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
    return nullptr;
  }
  auto& column = *downCast<BoundOperatorExpression>(filter).GetChildren()[0];
  if (column.GetExpressionClass() != ExpressionClass::BOUND_REF) {
    return nullptr;
  }
  const auto state_idx = downCast<BoundReferenceExpression>(column).Index();
  auto key = absl::c_find_if(keys, [&](const RecursiveCTEKeyProbe& key) {
    return state_scan.distinct_idx[key.state_key_idx] == state_idx;
  });
  return key == keys.end() ? nullptr : &*key;
}

static std::optional<RecursiveCTEKeyJoinSpec> PlanRecursiveKeyJoin(
  ClientContext& context, const LogicalComparisonJoin& op,
  const PhysicalOperator& left, const PhysicalOperator& right,
  RecursiveStateInput& state, bool state_on_left) {
  const auto join_type = GetRecursiveProbeJoinType(op.join_type, state_on_left);
  if (!join_type) {
    return std::nullopt;
  }
  const auto left_width = left.GetTypes().size();
  const auto probe_width = (state_on_left ? right : left).GetTypes().size();
  const auto probe_first = [&](idx_t column) {
    const bool on_left = column < left_width;
    const auto child_column = on_left ? column : column - left_width;
    return on_left == state_on_left ? probe_width + state.columns[child_column]
                                    : child_column;
  };

  auto& state_scan = state.scan.get();
  RecursiveCTEKeyJoinSpec spec{.join_type = *join_type,
                               .state_on_left = state_on_left};
  std::vector<JoinCondition> residual;
  for (auto& condition : op.conditions) {
    if (condition.IsEquality()) {
      auto key =
        (state_on_left ? condition.GetLHS() : condition.GetRHS()).Copy();
      RenumberColumns(key, [&](idx_t column) { return state.columns[column]; });
      const auto key_idx = MatchRecursiveStateKey(context, state_scan, *key);
      if (key_idx.IsValid() &&
          absl::c_none_of(spec.keys, [&](const RecursiveCTEKeyProbe& other) {
            return other.state_key_idx == key_idx.GetIndex();
          })) {
        spec.keys.push_back(
          {key_idx.GetIndex(), condition.GetComparisonType(),
           (state_on_left ? condition.GetRHS() : condition.GetLHS()).Copy()});
        continue;
      }
    }
    auto& added = residual.emplace_back(condition.Copy());
    if (added.IsComparison()) {
      RenumberColumns(added.LeftReference(), probe_first);
      RenumberColumns(added.RightReference(), [&](idx_t column) {
        return probe_first(left_width + column);
      });
    } else {
      RenumberColumns(added.JoinExpressionReference(), probe_first);
    }
  }
  if (spec.keys.empty()) {
    return std::nullopt;
  }
  const bool is_partial = spec.keys.size() < state_scan.distinct_idx.size();
  if (join_type == JoinType::SINGLE) {
    if (is_partial) {
      return std::nullopt;
    }
    spec.join_type = JoinType::LEFT;
  }
  if (join_type == JoinType::RIGHT_SEMI) {
    if (is_partial || !residual.empty()) {
      return std::nullopt;
    }
    spec.join_type = JoinType::INNER;
  }
  for (auto& filter : state.filters) {
    if (auto key = FindNotNullKey(state_scan, spec.keys, *filter)) {
      key->comparison = ExpressionType::COMPARE_EQUAL;
      continue;
    }
    RenumberColumns(filter, [&](idx_t column) { return probe_width + column; });
    residual.emplace_back(std::move(filter));
  }
  spec.condition = JoinCondition::CreateExpression(std::move(residual));
  if (spec.condition && spec.condition->IsVolatile()) {
    return std::nullopt;
  }
  absl::c_sort(spec.keys, [](const RecursiveCTEKeyProbe& left,
                             const RecursiveCTEKeyProbe& right) {
    return left.state_key_idx < right.state_key_idx;
  });

  spec.left_projection_map =
    PhysicalJoin::FillProjectionMap(left, op.left_projection_map);
  spec.right_projection_map =
    PhysicalJoin::FillProjectionMap(right, op.right_projection_map);
  auto& state_projection_map =
    state_on_left ? spec.left_projection_map : spec.right_projection_map;
  if (join_type == JoinType::SEMI || join_type == JoinType::ANTI) {
    state_projection_map.clear();
  } else if (join_type == JoinType::RIGHT_SEMI) {
    (state_on_left ? spec.right_projection_map : spec.left_projection_map)
      .clear();
  }
  for (auto& column : state_projection_map) {
    column = state.columns[column];
  }
  return spec;
}

PhysicalOperator& PhysicalPlanGenerator::PlanComparisonJoin(
  LogicalComparisonJoin& op) {
  // now visit the children
  D_ASSERT(op.children.size() == 2);
  idx_t lhs_cardinality = op.children[0]->EstimateCardinality(context);
  idx_t rhs_cardinality = op.children[1]->EstimateCardinality(context);
  auto& left = CreatePlan(*op.children[0]);
  auto& right = CreatePlan(*op.children[1]);
  left.estimated_cardinality = lhs_cardinality;
  right.estimated_cardinality = rhs_cardinality;
  for (const bool state_on_left : {false, true}) {
    auto state = FindRecursiveStateInput(state_on_left ? left : right,
                                         recursive_cte_planning);
    if (!state) {
      continue;
    }
    auto spec =
      PlanRecursiveKeyJoin(context, op, left, right, *state, state_on_left);
    if (!spec) {
      continue;
    }
    std::reference_wrapper<PhysicalOperator> probe =
      state_on_left ? right : left;
    const bool keeps_state_rows =
      op.join_type == (state_on_left ? JoinType::SEMI : JoinType::RIGHT_SEMI);
    if (keeps_state_rows && !AreKeysDistinct(probe, spec->keys)) {
      if (!state_on_left) {
        continue;
      }
      probe = PlanDistinctKeys(*this, context, probe, spec->keys);
    }
    auto& state_scan = state->scan.get();
    if (spec->keys.size() < state_scan.distinct_idx.size()) {
      std::vector<idx_t> state_key_indices;
      for (auto& key : spec->keys) {
        state_key_indices.push_back(key.state_key_idx);
      }
      RecursiveCTEPartialKeySpec partial_key(std::move(state_key_indices),
                                             state_scan.distinct_idx.size());
      if (!absl::c_linear_search(state_scan.partial_key_index_specs,
                                 partial_key)) {
        state_scan.partial_key_index_specs.push_back(std::move(partial_key));
      }
    }
    return Make<PhysicalRecursiveCTEKeyJoin>(op, probe.get(), state_scan,
                                             std::move(*spec));
  }

  if (op.conditions.empty()) {
    // no conditions: insert a cross product
    return Make<PhysicalCrossProduct>(op.types, left, right,
                                      op.estimated_cardinality);
  }

  idx_t has_range = 0;
  bool has_equality = op.HasEquality(has_range);
  bool can_merge = has_range > 0;
  bool can_iejoin = has_range >= 2 && planning_recursive_cte_depth == 0;
  switch (op.join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
      can_merge = can_merge && op.conditions.size() == 1;
      break;
    case JoinType::RIGHT_ANTI:
    case JoinType::RIGHT_SEMI:
      can_merge = can_merge && op.conditions.size() == 1;
      can_iejoin = false;
      break;
    default:
      break;
  }

  // TODO: Extend PWMJ to handle all comparisons and projection maps
  bool prefer_range_joins = Settings::Get<PreferRangeJoinsSetting>(context);
  prefer_range_joins = prefer_range_joins && can_iejoin;
  if (has_equality && !prefer_range_joins) {
    // pass separately to PhysicalHashJoin
    auto& join = Make<PhysicalHashJoin>(
      op, left, right, std::move(op.conditions), op.join_type,
      op.left_projection_map, op.right_projection_map, std::move(op.mark_types),
      op.estimated_cardinality, std::move(op.filter_pushdown));
    return join;
  }

  // the IE join applies both projection maps of an inner or outer join, the
  // nested loop join only applies the left one of a MARK join, and the
  // piecewise merge and blockwise joins emit full child layouts
  idx_t nested_loop_join_threshold =
    Settings::Get<NestedLoopJoinThresholdSetting>(context);
  if (left.estimated_cardinality < nested_loop_join_threshold ||
      right.estimated_cardinality < nested_loop_join_threshold) {
    can_iejoin = false;
    can_merge = false;
  }

  if (can_merge && can_iejoin) {
    idx_t merge_join_threshold =
      Settings::Get<MergeJoinThresholdSetting>(context);
    if (left.estimated_cardinality < merge_join_threshold ||
        right.estimated_cardinality < merge_join_threshold) {
      can_iejoin = false;
    }
  }

  if (can_iejoin) {
    const bool emits_full_left = op.join_type == JoinType::SEMI ||
                                 op.join_type == JoinType::ANTI ||
                                 op.join_type == JoinType::MARK;
    auto pruned =
      ExtractPrunedJoinProjection(op, left, right, emits_full_left, false);
    auto& join = Make<PhysicalIEJoin>(op, left, right, std::move(op.conditions),
                                      op.join_type, op.estimated_cardinality,
                                      std::move(op.filter_pushdown));
    return RestorePrunedJoinProjection(op, join, std::move(pruned));
  }
  if (can_merge) {
    // range join: use piecewise merge join, which emits full child layouts
    auto pruned = ExtractPrunedJoinProjection(op, left, right, true, true);
    auto& join = Make<PhysicalPiecewiseMergeJoin>(
      op, left, right, std::move(op.conditions), op.join_type,
      op.estimated_cardinality, std::move(op.filter_pushdown));
    return RestorePrunedJoinProjection(op, join, std::move(pruned));
  }
  if (PhysicalNestedLoopJoin::IsSupported(op.conditions, op.join_type)) {
    // inequality join: use nested loop, which only applies the left map of a
    // MARK join
    auto pruned = ExtractPrunedJoinProjection(
      op, left, right, op.join_type != JoinType::MARK, true);
    D_ASSERT(op.left_projection_map.empty() || op.join_type == JoinType::MARK);
    auto& join = Make<PhysicalNestedLoopJoin>(
      op, left, right, std::move(op.conditions), op.join_type,
      op.estimated_cardinality, std::move(op.filter_pushdown));
    return RestorePrunedJoinProjection(op, join, std::move(pruned));
  }

  for (auto& cond : op.conditions) {
    if (cond.IsComparison()) {
      RewriteJoinCondition(cond.RightReference(), left.types.size());
    }
  }
  auto pruned = ExtractPrunedJoinProjection(op, left, right, true, true);
  D_ASSERT(op.left_projection_map.empty());
  auto condition = JoinCondition::CreateExpression(std::move(op.conditions));
  auto& join =
    Make<PhysicalBlockwiseNLJoin>(op, left, right, std::move(condition),
                                  op.join_type, op.estimated_cardinality);
  return RestorePrunedJoinProjection(op, join, std::move(pruned));
}

static bool IsPruningMap(std::span<const ProjectionIndex> projection_map,
                         idx_t input_width) {
  if (projection_map.empty()) {
    return false;
  }
  if (projection_map.size() != input_width) {
    return true;
  }
  for (idx_t i = 0; i < projection_map.size(); i++) {
    if (projection_map[i].GetIndex() != i) {
      return true;
    }
  }
  return false;
}

PhysicalPlanGenerator::PrunedJoinProjection
PhysicalPlanGenerator::ExtractPrunedJoinProjection(
  LogicalJoin& op, const PhysicalOperator& left, const PhysicalOperator& right,
  bool expand_left, bool expand_right) {
  PrunedJoinProjection info;
  const auto left_width = left.GetTypes().size();
  const auto right_width = right.GetTypes().size();
  const bool emits_left = op.join_type != JoinType::RIGHT_SEMI &&
                          op.join_type != JoinType::RIGHT_ANTI;
  const bool emits_right = op.join_type != JoinType::SEMI &&
                           op.join_type != JoinType::ANTI &&
                           op.join_type != JoinType::MARK;
  info.expanded_left = expand_left && emits_left &&
                       IsPruningMap(op.left_projection_map, left_width);
  info.expanded_right = expand_right && emits_right &&
                        IsPruningMap(op.right_projection_map, right_width);
  // a full identity map selects everything: drop it for operators that require
  // an empty map
  if (expand_left && !info.expanded_left && !op.left_projection_map.empty()) {
    op.left_projection_map.clear();
  }
  if (expand_right && !info.expanded_right &&
      !op.right_projection_map.empty()) {
    op.right_projection_map.clear();
  }
  if (!info.expanded_left && !info.expanded_right) {
    return info;
  }
  info.active = true;
  info.original_types = op.types;
  if (info.expanded_left) {
    info.left_map = std::move(op.left_projection_map);
    op.left_projection_map.clear();
  }
  if (info.expanded_right) {
    info.right_map = std::move(op.right_projection_map);
    op.right_projection_map.clear();
  }
  // emitted layout: per side either the full input or the original mapped
  // columns, with the MARK column in between where the join type produces one
  std::vector<LogicalType> emitted;
  idx_t original_pos = 0;
  if (emits_left) {
    if (info.expanded_left) {
      auto& left_types = left.GetTypes();
      emitted.insert(emitted.end(), left_types.begin(), left_types.end());
      original_pos += info.left_map.size();
    } else {
      idx_t count = op.left_projection_map.empty()
                      ? left_width
                      : op.left_projection_map.size();
      emitted.insert(emitted.end(), info.original_types.begin(),
                     info.original_types.begin() + NumericCast<int64_t>(count));
      original_pos += count;
    }
  }
  if (op.join_type == JoinType::MARK) {
    emitted.push_back(info.original_types[original_pos]);
    original_pos++;
  }
  if (emits_right) {
    if (info.expanded_right) {
      auto& right_types = right.GetTypes();
      emitted.insert(emitted.end(), right_types.begin(), right_types.end());
    } else {
      emitted.insert(
        emitted.end(),
        info.original_types.begin() + NumericCast<int64_t>(original_pos),
        info.original_types.end());
    }
  }
  op.types = std::move(emitted);
  return info;
}

PhysicalOperator& PhysicalPlanGenerator::RestorePrunedJoinProjection(
  LogicalJoin& op, PhysicalOperator& join, PrunedJoinProjection info) {
  if (!info.active) {
    return join;
  }
  auto& emitted_types = join.GetTypes();
  const bool emits_left = op.join_type != JoinType::RIGHT_SEMI &&
                          op.join_type != JoinType::RIGHT_ANTI;
  const bool emits_right = op.join_type != JoinType::SEMI &&
                           op.join_type != JoinType::ANTI &&
                           op.join_type != JoinType::MARK;
  std::vector<std::unique_ptr<Expression>> select_list;
  select_list.reserve(info.original_types.size());
  idx_t emitted_pos = 0;
  if (emits_left) {
    idx_t emitted_left_width;
    if (info.expanded_left) {
      emitted_left_width = join.children[0].get().GetTypes().size();
      for (auto& entry : info.left_map) {
        auto index = entry.GetIndex();
        select_list.push_back(std::make_unique<BoundReferenceExpression>(
          emitted_types[index], index));
      }
    } else {
      emitted_left_width = op.left_projection_map.empty()
                             ? join.children[0].get().GetTypes().size()
                             : op.left_projection_map.size();
      for (idx_t i = 0; i < emitted_left_width; i++) {
        select_list.push_back(
          std::make_unique<BoundReferenceExpression>(emitted_types[i], i));
      }
    }
    emitted_pos += emitted_left_width;
  }
  if (op.join_type == JoinType::MARK) {
    select_list.push_back(std::make_unique<BoundReferenceExpression>(
      emitted_types[emitted_pos], emitted_pos));
    emitted_pos++;
  }
  if (emits_right) {
    if (info.expanded_right) {
      for (auto& entry : info.right_map) {
        auto index = emitted_pos + entry.GetIndex();
        select_list.push_back(std::make_unique<BoundReferenceExpression>(
          emitted_types[index], index));
      }
    } else {
      for (idx_t i = emitted_pos; i < emitted_types.size(); i++) {
        select_list.push_back(
          std::make_unique<BoundReferenceExpression>(emitted_types[i], i));
      }
    }
  }
  D_ASSERT(select_list.size() == info.original_types.size());
  auto& projection = Make<PhysicalProjection>(
    info.original_types, std::move(select_list), join.estimated_cardinality);
  projection.children.emplace_back(join);
  // callers of CreatePlan read the logical schema afterwards: restore it
  op.types = std::move(info.original_types);
  return projection;
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalComparisonJoin& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
      return PlanAsOfJoin(op);
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      return PlanComparisonJoin(op);
    default:
      throw InternalException(
        "Unrecognized operator type for LogicalComparisonJoin");
  }
}

}  // namespace duckdb
