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

#include "server/optimizer/grouping_sets.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <ranges>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/generic/common.hpp"
#include "server/optimizer/aggregate_rewrite_helper.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/set_operation.hpp"

namespace duckdb {
namespace {

static constexpr idx_t MOST_NESTED_SETS = 2048;

//! A single grouping set in the cascade, in the order in which it is computed
struct GroupingSetLevel {
  explicit GroupingSetLevel(idx_t grouping_set_idx)
    : grouping_set_idx(grouping_set_idx) {}

  //! The index of the grouping set (within LogicalAggregate::grouping_sets)
  //! computed by this level
  idx_t grouping_set_idx;
  //! The level this level aggregates over (invalid for the finest level, which
  //! aggregates the base data)
  optional_idx source_level;
  //! Whether this level is the source of another level (and must be
  //! materialized as a CTE)
  bool materialized = false;
  //! The table index of the materialized CTE (only set if materialized)
  TableIndex cte_index;
  //! The output types of this level: the group columns (in ascending group
  //! order), then the aggregate states
  std::vector<LogicalType> output_types;
  //! The output names of this level
  std::vector<Identifier> output_names;
  //! The aggregate computing this level
  std::unique_ptr<LogicalAggregate> aggregate;
};

bool CanCombineStates(const BoundAggregateExpression& aggregate) {
  if (aggregate.IsDistinct() || aggregate.GetOrderBys()) {
    // DISTINCT / ORDER BY aggregates cannot be computed by combining states of
    // a finer aggregation
    return false;
  }
  if (aggregate.StateExportMode() != AggregateStateExportMode::NONE) {
    // the aggregate already exports its state
    return false;
  }
  auto& function = aggregate.Function();
  if (function.IsHolistic()) {
    return false;
  }
  // mirror the requirements of ExportAggregateFunction::Bind so that binding
  // the export cannot fail
  return function.HasStateCombineCallback() &&
         !function.HasStateDestructorCallback() &&
         function.HasStateSizeCallback() &&
         function.HasStateFinalizeCallback() &&
         function.HasGetStateTypeCallback();
}

int64_t GetGroupingValue(
  const GroupingSet& grouping_set,
  const std::vector<ProjectionIndex>& grouping_function) {
  int64_t grouping_value = 0;
  for (idx_t i = 0; i < grouping_function.size(); i++) {
    if (!grouping_set.contains(grouping_function[i])) {
      // we do not group on this column in this grouping set
      grouping_value += 1LL << (grouping_function.size() - (i + 1));
    }
  }
  return grouping_value;
}

//! Order the grouping sets so that each set can be computed by re-aggregating
//! an already-computed superset
bool FindCascade(const std::vector<GroupingSet>& grouping_sets,
                 std::vector<GroupingSetLevel>& levels) {
  // order the grouping sets by size (descending) - supersets must be computed
  // before their subsets
  levels.reserve(grouping_sets.size());
  for (idx_t set_idx = 0; set_idx < grouping_sets.size(); set_idx++) {
    levels.emplace_back(set_idx);
  }
  absl::c_stable_sort(
    levels, [&](const GroupingSetLevel& a, const GroupingSetLevel& b) {
      return grouping_sets[a.grouping_set_idx].size() >
             grouping_sets[b.grouping_set_idx].size();
    });
  // each level is computed from the smallest already-computed level that is a
  // superset of it for ROLLUP this forms a chain, for CUBE a lattice rooted in
  // the complete grouping set. Thousands of levels are all computed from the
  // finest one, because every source is one more CTE around the plan
  const bool is_flat = grouping_sets.size() > MOST_NESTED_SETS;
  for (idx_t level_idx = 1; level_idx < levels.size(); level_idx++) {
    auto& grouping_set = grouping_sets[levels[level_idx].grouping_set_idx];
    for (idx_t source_idx = is_flat ? 1 : level_idx; source_idx > 0;
         source_idx--) {
      auto& source_set = grouping_sets[levels[source_idx - 1].grouping_set_idx];
      if (absl::c_includes(source_set, grouping_set)) {
        auto source_level = source_idx - 1;
        const auto first_level = levels[source_level].source_level;
        if (first_level.IsValid() &&
            grouping_sets[levels[first_level.GetIndex()].grouping_set_idx]
                .size() == grouping_set.size()) {
          source_level = first_level.GetIndex();
        }
        levels[level_idx].source_level = source_level;
        break;
      }
    }
    if (!levels[level_idx].source_level.IsValid()) {
      // no computed superset to compute this grouping set from - we cannot
      // cascade
      return false;
    }
  }
  return true;
}

//! Without aggregates and groups there is one row, whatever the input is
bool ReturnsOneRow(const LogicalAggregate& aggr,
                   const GroupingSet& grouping_set) {
  return grouping_set.empty() && aggr.expressions.empty();
}

void CopyGroupStats(const LogicalAggregate& aggr,
                    const GroupingSet& grouping_set, LogicalAggregate& branch) {
  if (aggr.group_stats.empty()) {
    return;
  }
  branch.group_stats.reserve(grouping_set.size());
  for (const auto group : grouping_set) {
    const auto& stats = aggr.group_stats[group];
    branch.group_stats.push_back(stats ? stats->ToUnique() : nullptr);
  }
}

}  // namespace

std::unique_ptr<LogicalOperator> GroupingSetsOptimizer::CreateRowBranch(
  const LogicalAggregate& aggr) {
  return CreateBranch(
    aggr, GroupingSet(),
    std::make_unique<LogicalDummyScan>(optimizer.binder.GenerateTableIndex()),
    TableIndex(), {});
}

std::unique_ptr<LogicalOperator> GroupingSetsOptimizer::CreateBranch(
  const LogicalAggregate& aggr, const GroupingSet& grouping_set,
  std::unique_ptr<LogicalOperator> source, TableIndex groups,
  std::vector<std::unique_ptr<Expression>> values) {
  std::vector<std::unique_ptr<Expression>> columns;
  columns.reserve(aggr.groups.size() + values.size() +
                  aggr.grouping_functions.size());
  idx_t position = 0;
  for (const auto group : ProjectionIndex::GetIndexes(aggr.groups.size())) {
    const auto& type = aggr.groups[group]->GetReturnType();
    if (grouping_set.contains(group)) {
      columns.push_back(std::make_unique<BoundColumnRefExpression>(
        type, ColumnBinding(groups, ProjectionIndex(position++))));
    } else {
      // this group is not part of the grouping set: emit NULL
      columns.push_back(std::make_unique<BoundConstantExpression>(Value(type)));
    }
  }
  columns.append_range(std::views::as_rvalue(values));
  // GROUPING() function calls are constant within a grouping set
  for (const auto& grouping_function : aggr.grouping_functions) {
    columns.push_back(std::make_unique<BoundConstantExpression>(
      Value::BIGINT(GetGroupingValue(grouping_set, grouping_function))));
  }
  auto result =
    std::make_unique<LogicalProjection>(optimizer.binder.GenerateTableIndex(),
                                        std::move(columns), std::move(source));
  result->CopyEstimateFrom(*result->children[0]);
  return result;
}

std::unique_ptr<LogicalOperator> GroupingSetsOptimizer::UnionBranches(
  const LogicalAggregate& aggr,
  std::vector<std::unique_ptr<LogicalOperator>> branches) {
  TableIndex outputs;
  std::unique_ptr<LogicalOperator> result;
  if (branches.size() == 1) {
    outputs = downCast<LogicalProjection>(*branches[0]).table_index;
    result = std::move(branches[0]);
  } else {
    outputs = optimizer.binder.GenerateTableIndex();
    result = std::make_unique<LogicalSetOperation>(
      outputs,
      aggr.groups.size() + aggr.expressions.size() +
        aggr.grouping_functions.size(),
      std::move(branches), LogicalOperatorType::LOGICAL_UNION, true);
  }
  result->CopyEstimateFrom(aggr);

  // replace the bindings of the original aggregate with the output
  idx_t output = 0;
  const auto map = [&](TableIndex index, idx_t columns) {
    for (idx_t i = 0; i < columns; i++) {
      replacement_map[ColumnBinding(index, ProjectionIndex(i))] =
        ColumnBinding(outputs, ProjectionIndex(output++));
    }
  };
  map(aggr.group_index, aggr.groups.size());
  map(aggr.aggregate_index, aggr.expressions.size());
  map(aggr.groupings_index, aggr.grouping_functions.size());
  return result;
}

void GroupingSetsOptimizer::ExpandOverInput(
  std::unique_ptr<LogicalOperator>& op) {
  auto& aggr = downCast<LogicalAggregate>(*op);
  const bool shares_input =
    absl::c_count_if(aggr.grouping_sets, [&](const GroupingSet& grouping_set) {
      return !ReturnsOneRow(aggr, grouping_set);
    }) > 1;
  std::vector<LogicalType> input_types;
  std::vector<Identifier> input_names;
  std::vector<ColumnBinding> input_bindings;
  TableIndex cte_index;
  if (shares_input) {
    AggregateRewriteHelper::StageAggregateInputs(
      optimizer, aggr, op->children[0],
      AggregateRewriteHelper::Staged::COMPUTED);
    op->children[0]->ResolveOperatorTypes();
    input_types = op->children[0]->types;
    input_names = LogicalCTERef::GenerateColumnNames("__grouping_sets_input",
                                                     input_types.size());
    input_bindings = op->children[0]->GetColumnBindings();
    cte_index = optimizer.binder.GenerateTableIndex();
  }

  std::vector<std::unique_ptr<LogicalOperator>> branches;
  branches.reserve(aggr.grouping_sets.size());
  for (const auto& grouping_set : aggr.grouping_sets) {
    if (ReturnsOneRow(aggr, grouping_set)) {
      branches.push_back(CreateRowBranch(aggr));
      continue;
    }
    column_binding_map_t<ColumnBinding> input_replacements;
    std::unique_ptr<LogicalOperator> input;
    if (shares_input) {
      input = AggregateRewriteHelper::CreateCTERef(
        optimizer, cte_index, input_types, input_names, input_bindings,
        input_replacements);
      input->CopyEstimateFrom(*op->children[0]);
    } else {
      input = std::move(op->children[0]);
    }

    std::vector<std::unique_ptr<Expression>> aggregates;
    aggregates.reserve(aggr.expressions.size());
    for (const auto& expr : aggr.expressions) {
      aggregates.push_back(
        AggregateRewriteHelper::CopyAndRebind(*expr, input_replacements));
    }
    auto branch = std::make_unique<LogicalAggregate>(
      optimizer.binder.GenerateTableIndex(),
      optimizer.binder.GenerateTableIndex(), std::move(aggregates));
    branch->groups.reserve(grouping_set.size());
    for (const auto group : grouping_set) {
      branch->groups.push_back(AggregateRewriteHelper::CopyAndRebind(
        *aggr.groups[group], input_replacements));
    }
    branch->children.push_back(std::move(input));
    branch->CopyEstimateFrom(aggr);
    CopyGroupStats(aggr, grouping_set, *branch);

    std::vector<std::unique_ptr<Expression>> values;
    values.reserve(aggr.expressions.size());
    AppendColumnRefs(values, branch->aggregate_index, aggr.expressions);
    const auto groups = branch->group_index;
    branches.push_back(CreateBranch(aggr, grouping_set, std::move(branch),
                                    groups, std::move(values)));
  }

  auto result = UnionBranches(aggr, std::move(branches));
  if (shares_input) {
    auto cte_name =
      Identifier(absl::StrCat("__grouping_sets_input_cte_", cte_index.index));
    auto input = LogicalProjection::CreateIdentity(
      optimizer.binder.GenerateTableIndex(), std::move(op->children[0]));
    result = std::make_unique<LogicalMaterializedCTE>(
      std::move(cte_name), cte_index, input_types.size(), std::move(input),
      std::move(result), CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
    result->CopyEstimateFrom(aggr);
  }
  result->ResolveOperatorTypes();
  op = std::move(result);
}

bool GroupingSetsOptimizer::TryCascade(std::unique_ptr<LogicalOperator>& op) {
  auto& aggr = downCast<LogicalAggregate>(*op);
  // the states of so few rows cost more than reading the rows for every set
  const bool has_few_rows =
    aggr.max_input_rows.IsValid() &&
    aggr.max_input_rows.GetIndex() <= STANDARD_VECTOR_SIZE;
  if (aggr.grouping_sets.size() == 1 || has_few_rows ||
      !absl::c_all_of(aggr.expressions, [](const auto& expr) {
        return CanCombineStates(downCast<BoundAggregateExpression>(*expr));
      })) {
    return false;
  }
  std::vector<GroupingSetLevel> levels;
  if (!FindCascade(aggr.grouping_sets, levels) ||
      ReturnsOneRow(aggr, aggr.grouping_sets[levels[0].grouping_set_idx])) {
    return false;
  }
  const idx_t aggregate_count = aggr.expressions.size();

  // build the per-level aggregates
  FunctionBinder function_binder(optimizer.context);
  std::vector<LogicalType> state_types;
  for (idx_t level_idx = 0; level_idx < levels.size(); level_idx++) {
    auto& level = levels[level_idx];
    auto& grouping_set = aggr.grouping_sets[level.grouping_set_idx];
    if (ReturnsOneRow(aggr, grouping_set)) {
      continue;
    }

    std::vector<std::unique_ptr<Expression>> level_groups;
    std::vector<std::unique_ptr<Expression>> level_aggregates;
    std::unique_ptr<LogicalOperator> level_child;
    level_groups.reserve(grouping_set.size());
    level_aggregates.reserve(aggregate_count);
    if (level_idx == 0) {
      // the finest level aggregates the base data and exports the aggregate
      // states
      for (auto& group_idx : grouping_set) {
        level_groups.push_back(aggr.groups[group_idx]->Copy());
      }
      // bind the aggregates
      for (auto& expr : aggr.expressions) {
        auto aggregate_copy = downCast<BoundAggregateExpression>(expr->Copy());
        auto export_aggregate =
          ExportAggregateFunction::Bind(std::move(aggregate_copy));
        if (!export_aggregate->GetReturnType().IsAggregateState()) {
          return false;
        }
        state_types.push_back(export_aggregate->GetReturnType());
        level_aggregates.push_back(std::move(export_aggregate));
      }
    } else {
      // coarser levels combine the aggregate states of their source level
      auto& source = levels[level.source_level.GetIndex()];
      if (!source.materialized) {
        source.materialized = true;
        source.cte_index = optimizer.binder.GenerateTableIndex();
      }
      auto& source_set = aggr.grouping_sets[source.grouping_set_idx];
      const auto cte_ref_index = optimizer.binder.GenerateTableIndex();
      level_child = std::make_unique<LogicalCTERef>(
        cte_ref_index, source.cte_index, source.output_types,
        source.output_names);
      level_child->CopyEstimateFrom(aggr);

      idx_t source_pos = 0;
      for (const auto group_idx : source_set) {
        if (grouping_set.contains(group_idx)) {
          level_groups.push_back(std::make_unique<BoundColumnRefExpression>(
            source.output_types[source_pos],
            ColumnBinding(cte_ref_index, ProjectionIndex(source_pos))));
        }
        source_pos++;
      }
      for (idx_t aggr_idx = 0; aggr_idx < aggregate_count; aggr_idx++) {
        std::vector<std::unique_ptr<Expression>> arguments;
        arguments.push_back(std::make_unique<BoundColumnRefExpression>(
          state_types[aggr_idx],
          ColumnBinding(cte_ref_index,
                        ProjectionIndex(source_set.size() + aggr_idx))));
        auto combine_function = GetBuiltinAggregateFunction(
          optimizer.context, CombineAggrFun::Name, {state_types[aggr_idx]});
        auto combine_aggregate = function_binder.BindAggregateFunction(
          std::move(combine_function), std::move(arguments));
        if (combine_aggregate->GetReturnType() != state_types[aggr_idx]) {
          return false;
        }
        level_aggregates.push_back(std::move(combine_aggregate));
      }
    }

    // fill in the output layout of this level: the group columns, followed by
    // the aggregate states
    for (auto& group_idx : grouping_set) {
      level.output_types.push_back(aggr.groups[group_idx]->GetReturnType());
      level.output_names.emplace_back(
        absl::StrCat("group_", group_idx.GetIndex()));
    }
    for (idx_t aggr_idx = 0; aggr_idx < aggregate_count; aggr_idx++) {
      level.output_types.push_back(state_types[aggr_idx]);
      level.output_names.emplace_back(absl::StrCat("state_", aggr_idx));
    }

    level.aggregate = std::make_unique<LogicalAggregate>(
      optimizer.binder.GenerateTableIndex(),
      optimizer.binder.GenerateTableIndex(), std::move(level_aggregates));
    level.aggregate->groups = std::move(level_groups);
    level.aggregate->CopyEstimateFrom(aggr);
    CopyGroupStats(aggr, grouping_set, *level.aggregate);
    if (level_child) {
      level.aggregate->children.push_back(std::move(level_child));
    }
  }

  // build the union branches - one branch per grouping set, in their original
  // order
  auto& finest = *levels[0].aggregate;
  std::vector<std::unique_ptr<LogicalOperator>> branches(levels.size());
  for (auto& level : levels) {
    auto& grouping_set = aggr.grouping_sets[level.grouping_set_idx];
    auto& branch = branches[level.grouping_set_idx];
    if (ReturnsOneRow(aggr, grouping_set)) {
      branch = CreateRowBranch(aggr);
      continue;
    }

    // the branch reads from a reference to the CTE if the level is
    // materialized, otherwise the level aggregate is inlined into the branch
    // directly
    auto groups = level.aggregate->group_index;
    auto states = level.aggregate->aggregate_index;
    idx_t first_state = 0;
    std::unique_ptr<LogicalOperator> source;
    if (level.materialized) {
      groups = states = optimizer.binder.GenerateTableIndex();
      first_state = grouping_set.size();
      source = std::make_unique<LogicalCTERef>(
        groups, level.cte_index, level.output_types, level.output_names);
      source->CopyEstimateFrom(aggr);
    } else {
      source = std::move(level.aggregate);
    }

    std::vector<std::unique_ptr<Expression>> values;
    values.reserve(aggregate_count);
    for (idx_t aggr_idx = 0; aggr_idx < aggregate_count; aggr_idx++) {
      auto state_ref = std::make_unique<BoundColumnRefExpression>(
        state_types[aggr_idx],
        ColumnBinding(states, ProjectionIndex(first_state + aggr_idx)));
      auto finalize_expr =
        optimizer.BindScalarFunction("finalize", std::move(state_ref));
      if (finalize_expr->GetReturnType() !=
          aggr.expressions[aggr_idx]->GetReturnType()) {
        return false;
      }
      values.push_back(std::move(finalize_expr));
    }
    branch = CreateBranch(aggr, grouping_set, std::move(source), groups,
                          std::move(values));
  }

  // from here on the rewrite can no longer fail - we can start modifying the
  // original plan attach the base input to the finest level
  finest.children.push_back(std::move(aggr.children[0]));
  auto result = UnionBranches(aggr, std::move(branches));

  // wrap the result in the materialized CTEs, finest level outermost so that
  // coarser levels can reference it
  for (idx_t level_idx = levels.size(); level_idx > 0; level_idx--) {
    auto& level = levels[level_idx - 1];
    if (!level.materialized) {
      continue;
    }
    auto cte_name =
      Identifier(absl::StrCat("__grouping_sets_cte_", level.cte_index.index));
    auto definition = LogicalProjection::CreateIdentity(
      optimizer.binder.GenerateTableIndex(), std::move(level.aggregate));
    auto cte = std::make_unique<LogicalMaterializedCTE>(
      std::move(cte_name), level.cte_index, level.output_types.size(),
      std::move(definition), std::move(result),
      CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
    cte->CopyEstimateFrom(aggr);
    result = std::move(cte);
  }

  result->ResolveOperatorTypes();
  op = std::move(result);
  return true;
}

bool GroupingSetsOptimizer::ExpandsNow(const LogicalAggregate& aggr) const {
  if (expanded == Expanded::REST || aggr.grouping_sets.size() == 1) {
    return true;
  }
  if (expanded == Expanded::SHARED ||
      aggr.grouping_sets.size() > MOST_NESTED_SETS) {
    return false;
  }
  return absl::c_any_of(aggr.expressions, [&](const auto& expr) {
    const auto& aggregate = downCast<BoundAggregateExpression>(*expr);
    const auto& function = aggregate.Function();
    return expanded == Expanded::DISTINCT
             ? aggregate.IsDistinct()
             : function.HasRewriteCallback() &&
                 function.GetRewritePolicy() ==
                   AggregateRewritePolicy::MANDATORY &&
                 aggregate.StateExportMode() !=
                   AggregateStateExportMode::STATE_EXPORT;
  });
}

void GroupingSetsOptimizer::VisitOperator(
  std::unique_ptr<LogicalOperator>& op) {
  VisitOperatorChildren(*op);
  RebindColumns(*op, replacement_map);
  if (op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return;
  }
  auto& aggr = downCast<LogicalAggregate>(*op);
  if (aggr.GroupsOnce()) {
    return;
  }
  if (aggr.grouping_sets.empty()) {
    const auto groups = ProjectionIndex::GetIndexes(aggr.groups.size());
    aggr.grouping_sets.emplace_back(groups.begin(), groups.end());
  }
  if (ExpandsNow(aggr)) {
    ExpandOverInput(op);
  } else if (expanded != Expanded::SHARED || !TryCascade(op)) {
    leaves_sets = true;
  }
}

}  // namespace duckdb
