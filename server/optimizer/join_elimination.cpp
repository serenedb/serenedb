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

#include "server/optimizer/join_elimination.hpp"

#include <absl/algorithm/container.h>

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/recursive_cte.hpp"
#include "server/planner/operator/type.hpp"

namespace duckdb {

static optional_idx InnerChildIndex(JoinType join_type) {
  switch (join_type) {
    case JoinType::LEFT:
    case JoinType::SINGLE:
      return 1;
    case JoinType::RIGHT:
      return 0;
    default:
      return optional_idx();
  }
}

static column_binding_set_t GroupsOfOneTable(const LogicalAggregate& aggr) {
  column_binding_set_t result;
  for (auto& group : aggr.groups) {
    if (group->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      return {};
    }
    result.insert(downCast<BoundColumnRefExpression>(*group).Binding());
  }
  for (auto& binding : result) {
    if (binding.table_index != result.begin()->table_index) {
      return {};
    }
  }
  return result;
}

void PlanPositions::Build(LogicalOperator& op) {
  auto position = next_position++;
  for (auto table_index : op.GetTableIndex()) {
    auto entry = table_positions.emplace(table_index, optional_idx(position));
    if (!entry.second) {
      entry.first->second = optional_idx();
    }
  }
  for (auto& child : op.children) {
    Build(*child);
  }
  subtrees.emplace(op, std::make_pair(position, next_position));
}

bool PlanPositions::InSubtree(LogicalOperator& subtree_root,
                              TableIndex table_index) const {
  auto table = table_positions.find(table_index);
  if (table == table_positions.end() || !table->second.IsValid()) {
    return true;
  }
  auto subtree = subtrees.find(subtree_root);
  if (subtree == subtrees.end()) {
    return true;
  }
  auto position = table->second.GetIndex();
  return position >= subtree->second.first && position < subtree->second.second;
}

void JoinElimination::OptimizeChildren(LogicalOperator& op,
                                       optional_ptr<LogicalOperator> parent,
                                       idx_t idx) {
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    if (!parent) {
      return;
    }
    D_ASSERT(!pipe_info.join_parent);
    pipe_info.join_parent = parent;
    pipe_info.join_index = idx;
    auto inner_idx =
      InnerChildIndex(downCast<LogicalComparisonJoin>(op).join_type);
    if (inner_idx.IsValid()) {
      for (auto& binding :
           op.children[inner_idx.GetIndex()]->GetColumnBindings()) {
        if (referenced_tables.find(binding.table_index) !=
            referenced_tables.end()) {
          pipe_info.inner_referenced_above = true;
          break;
        }
      }
      if (!pipe_info.inner_referenced_above &&
          !pipe_info.distinct_groups.empty()) {
        auto outer_bindings =
          op.children[1 - inner_idx.GetIndex()]->GetColumnBindings();
        pipe_info.outer_distinct_above = ContainDistinctGroup(outer_bindings);
      }
    }
    VisitOperatorExpressions(op);
    left_child = CreateChildren(op, 0);
    right_child = CreateChildren(op, 1);
    left_child->OptimizeInternal(std::move(op.children[0]));
    right_child->OptimizeInternal(std::move(op.children[1]));
    return;
  }

  VisitOperatorExpressions(op);

  switch (op.type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggr = downCast<LogicalAggregate>(op);
      if (aggr.grouping_sets.size() > 1) {
        break;
      }
      if (auto input_group = GroupsOfOneTable(aggr);
          !input_group.empty() && aggr.IgnoresDuplicates()) {
        const auto input_index = input_group.begin()->table_index;
        pipe_info.distinct_groups[input_index] = std::move(input_group);
      }
      // only resolve group by columns for now
      column_binding_set_t distinct_group;
      TableIndex table_idx = aggr.group_index;
      for (idx_t i = 0; i < aggr.groups.size(); i++) {
        distinct_group.insert(
          ColumnBinding(aggr.group_index, ProjectionIndex(i)));
      }
      if (!distinct_group.empty()) {
        pipe_info.distinct_groups[table_idx] = std::move(distinct_group);
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(op);
      irs::containers::FlatHashMap<idx_t, std::vector<idx_t>> reference_records;
      // for select distinct * from table, first projection then distinct.
      // distinct_groups has record projection table id for select * from table
      // group by col, first aggregate then projection. projection has aggregate
      // table id.

      // before traverse children, first check whether any distinct group ref
      // this projection
      auto it = pipe_info.distinct_groups.find(projection.table_index);
      if (it != pipe_info.distinct_groups.end()) {
        column_binding_set_t new_distinct_group;
        auto& start_expr = projection.GetExpression(*it->second.begin());
        if (start_expr.GetExpressionType() !=
            ExpressionType::BOUND_COLUMN_REF) {
          // if the expression is not a column ref, we cannot eliminate the join
          break;
        }
        bool could_add = true;
        auto ref_id =
          downCast<BoundColumnRefExpression>(start_expr).Binding().table_index;
        for (auto& col : it->second) {
          auto& expression = projection.GetExpression(col);
          if (expression.GetExpressionType() !=
              ExpressionType::BOUND_COLUMN_REF) {
            // if the expression is not a column ref, we cannot eliminate the
            // join
            could_add = false;
            break;
          }
          auto& col_ref = downCast<BoundColumnRefExpression>(expression);
          if (ref_id != col_ref.Binding().table_index) {
            could_add = false;
            break;
          }
          new_distinct_group.insert(col_ref.Binding());
        }
        if (could_add) {
          pipe_info.distinct_groups[ref_id] = std::move(new_distinct_group);
        }
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      auto& ref = downCast<LogicalCTERef>(op);
      if (auto cte = distinct_ctes.find(ref.cte_index);
          cte != distinct_ctes.end()) {
        auto& group = pipe_info.distinct_groups[ref.table_index];
        for (auto column : cte->second) {
          group.insert(ColumnBinding(ref.table_index, column));
        }
      }
      break;
    }
    default:
      break;
  }

  if (op.children.size() == 1) {
    selections.Add({op, 0});
    irs::containers::FlatHashMap<TableIndex, column_binding_set_t>
      distinct_groups_above;
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_GET:
      case LogicalOperatorType::LOGICAL_UNNEST:
        distinct_groups_above = pipe_info.distinct_groups;
        OptimizeChildren(*op.children[0], op, idx);
        pipe_info.distinct_groups = std::move(distinct_groups_above);
        break;
      case LogicalOperatorType::LOGICAL_LIMIT:
      case LogicalOperatorType::LOGICAL_TOP_N:
      case LogicalOperatorType::LOGICAL_SAMPLE:
      case LogicalOperatorType::LOGICAL_WINDOW:
        distinct_groups_above.swap(pipe_info.distinct_groups);
        OptimizeChildren(*op.children[0], op, idx);
        pipe_info.distinct_groups.merge(distinct_groups_above);
        break;
      default:
        OptimizeChildren(*op.children[0], op, idx);
        break;
    }
  } else {
    OptimizeInputs(op);
    return;
  }

  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(op);
      // after traversed children, here check whether any distinct group added
      // in children
      irs::containers::FlatHashMap<TableIndex, DistinctGroupRef>
        ref_table_columns;
      for (idx_t proj_idx = 0; proj_idx < projection.expressions.size();
           proj_idx++) {
        auto& expression = projection.expressions[proj_idx];
        if (expression->GetExpressionType() ==
            ExpressionType::BOUND_COLUMN_REF) {
          auto& col_ref = downCast<BoundColumnRefExpression>(*expression);
          auto distinct_group_it =
            pipe_info.distinct_groups.find(col_ref.Binding().table_index);
          if (distinct_group_it == pipe_info.distinct_groups.end()) {
            continue;
          }
          if (ref_table_columns.find(col_ref.Binding().table_index) ==
              ref_table_columns.end()) {
            auto ref = DistinctGroupRef();
            for (auto& col : distinct_group_it->second) {
              ref.ref_column_ids.insert(col.column_index);
            }
            ref_table_columns[col_ref.Binding().table_index] = ref;
          }
          ref_table_columns[col_ref.Binding().table_index]
            .distinct_group.insert(
              ColumnBinding(projection.table_index, ProjectionIndex(proj_idx)));
          ref_table_columns[col_ref.Binding().table_index].ref_column_ids.erase(
            col_ref.Binding().column_index);
        }
      }
      for (auto& refs : ref_table_columns) {
        if (refs.second.ref_column_ids.empty()) {
          pipe_info.distinct_groups[projection.table_index] =
            std::move(refs.second.distinct_group);
        }
      }
      break;
    }
    default:
      D_ASSERT(op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
      break;
  }
}

void JoinElimination::OptimizeInputs(LogicalOperator& op) {
  children_root = op;
  children.reserve(op.children.size());
  std::vector<ColumnBinding> cte_columns;
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    cte_columns = op.children[0]->GetColumnBindings();
  }
  for (idx_t child_idx = 0; child_idx < op.children.size(); child_idx++) {
    auto child_optimizer = CreateChildren(op, child_idx);
    child_optimizer->OptimizeInternal(std::move(op.children[child_idx]));
    if (child_idx == 0 && !cte_columns.empty()) {
      AddDistinctCTE(downCast<LogicalMaterializedCTE>(op).table_index,
                     cte_columns, child_optimizer->pipe_info);
    }
    children.emplace_back(std::move(child_optimizer));
  }
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    for (auto& group : children[1]->pipe_info.distinct_groups) {
      pipe_info.distinct_groups.insert(group);
    }
  } else if (op.type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    auto& cte = downCast<LogicalRecursiveCTE>(op);
    if (!cte.key_targets.empty()) {
      auto& group = pipe_info.distinct_groups[cte.table_index];
      for (auto& key : cte.key_targets) {
        group.insert(downCast<BoundColumnRefExpression>(*key).Binding());
      }
    }
  }
}

void JoinElimination::AddDistinctCTE(
  TableIndex cte_index, const std::vector<ColumnBinding>& cte_columns,
  const PipelineInfo& definition) {
  for (auto& [table_index, group] : definition.distinct_groups) {
    std::vector<ProjectionIndex> distinct_columns;
    for (auto& binding : group) {
      if (auto found = absl::c_find(cte_columns, binding);
          found != cte_columns.end()) {
        distinct_columns.emplace_back(found - cte_columns.begin());
      }
    }
    if (distinct_columns.size() == group.size()) {
      distinct_ctes[cte_index] = std::move(distinct_columns);
      return;
    }
  }
}

std::unique_ptr<LogicalOperator> JoinElimination::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  positions.Build(*op);
  OptimizeInternal(std::move(op));
  if (pipe_info.join_parent || !children.empty()) {
    pipe_info.root = TryEliminateJoin();
  }
  return std::move(pipe_info.root);
}

void JoinElimination::OptimizeInternal(std::unique_ptr<LogicalOperator> op) {
  pipe_info.root = std::move(op);
  OptimizeChildren(*pipe_info.root, nullptr, 0);
  for (auto table_index : references) {
    auto entry = referenced_tables.find(table_index);
    D_ASSERT(entry != referenced_tables.end());
    if (--entry->second == 0) {
      referenced_tables.erase(entry);
    }
  }
  references.clear();
}

std::unique_ptr<LogicalOperator> JoinElimination::TryEliminateJoin() {
  D_ASSERT(pipe_info.root);
  if (!children.empty()) {
    D_ASSERT(!pipe_info.join_parent);
    D_ASSERT(children_root);
    D_ASSERT(children.size() == children_root->children.size());

    for (idx_t idx = 0; idx < children.size(); idx++) {
      children_root->children[idx] = children[idx]->TryEliminateJoin();
      removed_join = removed_join || children[idx]->removed_join;
    }
  } else if (pipe_info.join_parent) {
    auto& join_op = pipe_info.join_parent->children[pipe_info.join_index];
    join_op->children[0] = left_child->TryEliminateJoin();
    join_op->children[1] = right_child->TryEliminateJoin();
    removed_join = left_child->removed_join || right_child->removed_join;

    auto& join = downCast<LogicalComparisonJoin>(*join_op);
    auto inner_idx = InnerChildIndex(join.join_type);
    if (inner_idx.IsValid() && CanEliminateJoin(join, inner_idx.GetIndex())) {
      join_op = std::move(join_op->children[1 - inner_idx.GetIndex()]);
      removed_join = true;
    }
  }
  if (removed_join) {
    selections.Restore();
  }
  return std::move(pipe_info.root);
}

bool JoinElimination::CanEliminateJoin(LogicalComparisonJoin& join,
                                       idx_t inner_idx) {
  auto& inner_child = inner_idx == 0 ? *left_child : *right_child;
  if (join.filter_pushdown) {
    return false;
  }
  // ensure join output columns only contains outer table columns
  if (pipe_info.inner_referenced_above) {
    return false;
  }
  for (auto& distinct : inner_child.pipe_info.distinct_groups) {
    pipe_info.distinct_groups[distinct.first] = distinct.second;
  }
  if (pipe_info.distinct_groups.empty()) {
    return false;
  }
  // 1. TODO: guarantee by primary/foreign key
  // 2. join result columns in join condition contains a whole distinct group
  if (join.join_type == JoinType::SINGLE || pipe_info.outer_distinct_above) {
    return true;
  }
  // 3. inner table join condition columns contains a whole distinct group
  std::vector<ColumnBinding> col_bindings;
  col_bindings.reserve(join.conditions.size());
  for (auto& condition : join.conditions) {
    if (!condition.IsEquality() ||
        condition.GetLHS().GetExpressionType() !=
          ExpressionType::BOUND_COLUMN_REF ||
        condition.GetRHS().GetExpressionType() !=
          ExpressionType::BOUND_COLUMN_REF) {
      return false;
    }
    auto& inner_key = inner_idx == 0 ? condition.GetLHS() : condition.GetRHS();
    col_bindings.push_back(
      downCast<BoundColumnRefExpression>(inner_key).Binding());
  }
  return ContainDistinctGroup(col_bindings);
}

bool JoinElimination::ContainDistinctGroup(
  std::vector<ColumnBinding>& column_bindings) {
  if (column_bindings.empty()) {
    return false;
  }
  auto it = pipe_info.distinct_groups.find(column_bindings[0].table_index);
  if (it == pipe_info.distinct_groups.end()) {
    return false;
  }
  irs::containers::FlatHashSet<ProjectionIndex> used_column_ids;
  for (auto& binding : column_bindings) {
    if (it->second.find(binding) == it->second.end()) {
      continue;
    }
    used_column_ids.emplace(binding.column_index);
  }
  return used_column_ids.size() == it->second.size();
}

std::unique_ptr<Expression> JoinElimination::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  referenced_tables[expr.Binding().table_index]++;
  references.push_back(expr.Binding().table_index);
  return nullptr;
}

}  // namespace duckdb
