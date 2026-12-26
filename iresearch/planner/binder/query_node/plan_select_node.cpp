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

#include <absl/algorithm/container.h>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/function/scalar/system_functions.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> Binder::PlanFilter(
  std::unique_ptr<Expression> condition,
  std::unique_ptr<LogicalOperator> root) {
  PlanSubqueries(condition, root);
  auto filter = std::make_unique<LogicalFilter>(std::move(condition));
  filter->AddChild(std::move(root));
  return std::move(filter);
}

bool Binder::DebugAggregateStateExportVerify(
  BoundSelectNode& statement, std::unique_ptr<LogicalOperator>& root) {
  if (!SDB_FAILURE_ARMED("verify_aggregate_state_export")) {
    return false;
  }
  if (statement.groups.grouping_sets.size() > 1 ||
      !statement.grouping_functions.empty()) {
    // verification is not supported with multiple grouping sets / grouping
    // functions (yet?)
    return false;
  }
  for (auto& aggr : statement.aggregates) {
    if (aggr->GetAlias() == "__collated_group") {
      // collated GROUP BY adds first() aggregates to preserve original values -
      // skip verification since ExtractPivotAggregates relies on the
      // __collated_group alias to filter them out
      return false;
    }
    auto& res_type = aggr->GetReturnType();
    if (res_type.IsAggregateState()) {
      // already an aggregate state export - skip verification
      return false;
    }
  }

  // we transform a query like "SELECT grp, SUM(col) FROM tbl GROUP BY grp" into
  // "SELECT grp, first(finalize(sum_state)) FROM (SELECT grp, SUM(col)
  // export_state FROM tbl GROUP BY grp) GROUP BY grp the second grouping is
  // technically not necessary - we add this just so that subsequent binding
  // remains correct first push an aggregate that actually does the state export
  std::vector<std::unique_ptr<Expression>> finalize_expressions;
  std::vector<std::unique_ptr<Expression>> final_group_expressions;
  std::vector<std::unique_ptr<Expression>> final_aggregates;
  auto intermediate_group_index = GenerateTableIndex();
  auto intermediate_aggregate_index = GenerateTableIndex();
  auto intermediate_proj_index = GenerateTableIndex();
  // push references to any groups first
  for (idx_t grp_idx = 0; grp_idx < statement.groups.group_expressions.size();
       grp_idx++) {
    auto& group = statement.groups.group_expressions[grp_idx];
    auto group_ref = std::make_unique<BoundColumnRefExpression>(
      group->GetReturnType(),
      ColumnBinding(intermediate_group_index, ProjectionIndex(grp_idx)));

    auto final_group_ref = std::make_unique<BoundColumnRefExpression>(
      group->GetReturnType(),
      ColumnBinding(intermediate_proj_index,
                    ProjectionIndex(finalize_expressions.size())));

    finalize_expressions.push_back(std::move(group_ref));
    final_group_expressions.push_back(std::move(final_group_ref));
  }
  FunctionBinder function_binder(*this);
  for (idx_t aggr_idx = 0; aggr_idx < statement.aggregates.size(); aggr_idx++) {
    auto& aggr = statement.aggregates[aggr_idx];
    auto aggr_expr = downCast<BoundAggregateExpression>(std::move(aggr));
    aggr = ExportAggregateFunction::Bind(std::move(aggr_expr));

    // create a reference to the exported aggregate state
    auto aggr_state_ref = std::make_unique<BoundColumnRefExpression>(
      aggr->GetReturnType(),
      ColumnBinding(intermediate_aggregate_index, ProjectionIndex(aggr_idx)));

    // create the "finalize" expression
    std::vector<std::unique_ptr<Expression>> finalize_children;
    finalize_children.push_back(std::move(aggr_state_ref));
    auto result = function_binder.BindScalarFunction(
      "finalize", std::move(finalize_children));

    // create the "first" expression
    std::vector<std::unique_ptr<Expression>> first_children;
    first_children.push_back(std::make_unique<BoundColumnRefExpression>(
      result->GetReturnType(),
      ColumnBinding(intermediate_proj_index,
                    ProjectionIndex(finalize_expressions.size()))));
    auto first_fun =
      BindBuiltinAggregate(context, "first", std::move(first_children));

    finalize_expressions.push_back(std::move(result));
    final_aggregates.push_back(std::move(first_fun));
  }

  // create the initial aggregate that performs the aggregate state export
  auto aggregate = std::make_unique<LogicalAggregate>(
    intermediate_group_index, intermediate_aggregate_index,
    std::move(statement.aggregates));
  aggregate->groups = std::move(statement.groups.group_expressions);
  aggregate->grouping_sets = statement.groups.grouping_sets;
  aggregate->AddChild(std::move(root));

  // now push the projection that finalizes the states
  auto proj = std::make_unique<LogicalProjection>(
    intermediate_proj_index, std::move(finalize_expressions));
  proj->AddChild(std::move(aggregate));

  // in order for bindings after this point to be correct, we need to push
  // another aggregate this just does grp1, grp2, FIRST(finalize_result), etc
  auto final_aggr = std::make_unique<LogicalAggregate>(
    statement.group_index, statement.aggregate_index,
    std::move(final_aggregates));
  final_aggr->groups = std::move(final_group_expressions);
  final_aggr->grouping_sets = std::move(statement.groups.grouping_sets);
  final_aggr->AddChild(std::move(proj));
  root = std::move(final_aggr);
  return true;
}

namespace {

struct LateralReference {
  ColumnBinding binding;
  LogicalType type;
};

std::vector<LateralReference> CollectReferences(const Expression& expr) {
  std::vector<LateralReference> references;
  column_binding_set_t seen;
  ExpressionIterator::VisitExpressionClass(
    expr, ExpressionClass::BOUND_COLUMN_REF, [&](const Expression& child) {
      auto& column_ref = downCast<BoundColumnRefExpression>(child);
      if (column_ref.Depth() == 0 && seen.insert(column_ref.Binding()).second) {
        references.push_back(
          {column_ref.Binding(), column_ref.GetReturnType()});
      }
    });
  return references;
}

void RebindColumns(std::unique_ptr<Expression>& expr,
                   const column_binding_map_t<ColumnBinding>& bindings) {
  ExpressionIterator::VisitExpressionClassMutable(
    expr, ExpressionClass::BOUND_COLUMN_REF,
    [&](std::unique_ptr<Expression>& child) {
      auto& column_ref = downCast<BoundColumnRefExpression>(*child);
      if (column_ref.Depth() != 0) {
        return;
      }
      auto entry = bindings.find(column_ref.Binding());
      if (entry != bindings.end()) {
        column_ref.BindingMutable() = entry->second;
      }
    });
}

bool HasVolatileInput(const BoundAggregateExpression& aggregate) {
  const auto is_volatile = [](const std::unique_ptr<Expression>& expr) {
    return expr->IsVolatile();
  };
  return absl::c_any_of(aggregate.GetChildren(), is_volatile) ||
         (aggregate.GetOrderBys() &&
          absl::c_any_of(aggregate.GetOrderBys()->orders,
                         [&](const BoundOrderByNode& order) {
                           return is_volatile(order.expression);
                         }));
}

struct StagedKey {
  std::unique_ptr<Expression> value;
  std::unique_ptr<Expression> column;
  idx_t groups = 0;
};

void StageAggregateInputs(Binder& binder, BoundSelectNode& statement,
                          std::unique_ptr<LogicalOperator>& root) {
  auto& groups = statement.groups.group_expressions;
  auto& aggregates = statement.aggregates;
  TableIndex index;
  std::vector<std::unique_ptr<Expression>> expressions;
  const auto stage = [&](std::unique_ptr<Expression> expr) {
    if (!index.IsValid()) {
      index = binder.GenerateTableIndex();
    }
    auto ref = std::make_unique<BoundColumnRefExpression>(
      expr->GetAlias(), expr->GetReturnType(),
      ColumnBinding(index, ProjectionIndex(expressions.size())));
    expressions.push_back(std::move(expr));
    return ref;
  };
  const auto project = [&] {
    if (expressions.empty()) {
      return;
    }
    column_binding_map_t<ColumnBinding> passed;
    const auto pass_through = [&](std::unique_ptr<Expression>& expr) {
      ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        expr, [&](BoundColumnRefExpression& column_ref,
                  std::unique_ptr<Expression>&) {
          if (column_ref.Depth() != 0 ||
              column_ref.Binding().table_index == index) {
            return;
          }
          auto entry = passed.try_emplace(column_ref.Binding(), index,
                                          ProjectionIndex(expressions.size()));
          if (entry.second) {
            expressions.push_back(std::make_unique<BoundColumnRefExpression>(
              column_ref.GetAlias(), column_ref.GetReturnType(),
              column_ref.Binding()));
          }
          column_ref.BindingMutable() = entry.first->second;
        });
    };
    for (auto& group : groups) {
      pass_through(group);
    }
    for (auto& aggregate : aggregates) {
      pass_through(aggregate);
    }
    auto projection =
      std::make_unique<LogicalProjection>(index, std::move(expressions));
    projection->AddChild(std::move(root));
    root = std::move(projection);
    index = TableIndex();
    expressions.clear();
  };

  std::vector<StagedKey> keys;
  std::vector<optional_idx> key_of_group(groups.size());
  const auto& collated_groups = statement.bind_state.collated_groups;
  for (auto group_idx : ProjectionIndex::GetIndexes(groups.size())) {
    if (!groups[group_idx]->IsVolatile()) {
      continue;
    }
    auto collated = collated_groups.find(group_idx);
    const auto& value =
      collated != collated_groups.end()
        ? downCast<BoundAggregateExpression>(*aggregates[collated->second])
            .GetChildren()[0]
        : groups[group_idx];
    auto key = absl::c_find_if(keys, [&](const StagedKey& staged) {
      return staged.value->Equals(*value);
    });
    if (key == keys.end()) {
      keys.push_back({value->Copy(), nullptr, 0});
      key = keys.end() - 1;
    }
    key->groups++;
    key_of_group[group_idx.GetIndex()] = NumericCast<idx_t>(key - keys.begin());
  }
  const auto key_column = [&](StagedKey& key) {
    if (!key.column) {
      key.column = stage(key.value->Copy());
    }
    return key.column->Copy();
  };
  const auto read_keys = [&](this const auto& self,
                             std::unique_ptr<Expression>& input) -> void {
    auto key = absl::c_find_if(keys, [&](const StagedKey& staged) {
      return staged.value->Equals(*input);
    });
    if (key != keys.end()) {
      input = key_column(*key);
      return;
    }
    ExpressionIterator::EnumerateChildren(*input, self);
  };
  if (!keys.empty()) {
    for (auto& aggregate : aggregates) {
      ExpressionIterator::EnumerateChildren(*aggregate, read_keys);
    }
  }
  for (auto group_idx : ProjectionIndex::GetIndexes(groups.size())) {
    if (!key_of_group[group_idx.GetIndex()].IsValid()) {
      continue;
    }
    auto& key = keys[key_of_group[group_idx.GetIndex()].GetIndex()];
    if (!key.column && key.groups == 1) {
      continue;
    }
    auto column = key_column(key);
    if (collated_groups.contains(group_idx)) {
      ExpressionBinder::PushCollation(binder.context, column,
                                      column->GetReturnType(),
                                      CollationType::EQUALITY_COLLATIONS);
    }
    groups[group_idx] = std::move(column);
  }

  for (auto& expr : aggregates) {
    auto& aggregate = downCast<BoundAggregateExpression>(*expr);
    if (!aggregate.GetFilter() || !HasVolatileInput(aggregate)) {
      continue;
    }
    const auto reads_staged = [&](const LateralReference& reference) {
      return reference.binding.table_index == index;
    };
    if (absl::c_any_of(CollectReferences(*aggregate.GetFilter()),
                       reads_staged)) {
      project();
    }
    auto filter = stage(std::move(aggregate.GetFilterMutable()));
    const auto guard = [&](std::unique_ptr<Expression>& input) {
      if (input->IsVolatile()) {
        auto type = input->GetReturnType();
        input = std::make_unique<BoundCaseExpression>(
          filter->Copy(), std::move(input),
          std::make_unique<BoundConstantExpression>(Value(type)));
      }
    };
    for (auto& child : aggregate.GetChildrenMutable()) {
      guard(child);
    }
    if (aggregate.GetOrderBys()) {
      for (auto& order : aggregate.GetOrderBysMutable()->orders) {
        guard(order.expression);
      }
    }
    aggregate.GetFilterMutable() = std::move(filter);
  }
  project();
}

}  // namespace

std::unique_ptr<LogicalOperator> Binder::PlanLateralAliases(
  BoundSelectNode& statement, std::unique_ptr<LogicalOperator> root) {
  auto& select_list = statement.select_list;
  const auto lateral = statement.lateral_index;
  const idx_t count = select_list.size();
  std::vector<std::vector<LateralReference>> references(count);
  std::vector<idx_t> levels(count, 0);
  std::vector<bool> referenced(count, false);
  idx_t level_count = 0;
  for (idx_t i = 0; i < count; i++) {
    references[i] = CollectReferences(*select_list[i]);
    for (auto& reference : references[i]) {
      if (reference.binding.table_index != lateral) {
        continue;
      }
      const auto source = reference.binding.column_index.GetIndex();
      referenced[source] = true;
      levels[i] = std::max(levels[i], levels[source] + 1);
      level_count = std::max(level_count, levels[source] + 1);
    }
  }

  column_binding_map_t<ColumnBinding> current;
  for (idx_t level = 0; level < level_count; level++) {
    const auto index = GenerateTableIndex();
    std::vector<std::unique_ptr<Expression>> expressions;
    column_binding_map_t<ColumnBinding> next;
    for (idx_t i = 0; i < count; i++) {
      if (!referenced[i] || levels[i] != level) {
        continue;
      }
      RebindColumns(select_list[i], current);
      const ColumnBinding source(lateral, ProjectionIndex(i));
      next[source] = ColumnBinding(index, ProjectionIndex(expressions.size()));
      auto type = select_list[i]->GetReturnType();
      auto alias = select_list[i]->GetAlias();
      expressions.push_back(std::move(select_list[i]));
      select_list[i] = std::make_unique<BoundColumnRefExpression>(
        std::move(alias), type, source);
      references[i] = {LateralReference{source, std::move(type)}};
    }
    for (auto& item_references : references) {
      for (auto& reference : item_references) {
        if (next.find(reference.binding) != next.end()) {
          continue;
        }
        auto input = current.find(reference.binding);
        if (reference.binding.table_index == lateral &&
            input == current.end()) {
          continue;
        }
        next[reference.binding] =
          ColumnBinding(index, ProjectionIndex(expressions.size()));
        expressions.push_back(std::make_unique<BoundColumnRefExpression>(
          reference.type,
          input == current.end() ? reference.binding : input->second));
      }
    }
    auto projection =
      std::make_unique<LogicalProjection>(index, std::move(expressions));
    projection->AddChild(std::move(root));
    root = std::move(projection);
    current = std::move(next);
  }
  for (auto& expr : select_list) {
    RebindColumns(expr, current);
  }
  return root;
}

std::unique_ptr<LogicalOperator> Binder::CreatePlan(
  BoundSelectNode& statement) {
  D_ASSERT(statement.from_table.plan);
  auto root = std::move(statement.from_table.plan);

  auto plan_unnests = [&](BoundUnnestMap& unnests) {
    for (idx_t i = unnests.size(); i > 0; i--) {
      auto unnest_depth = i - 1;
      auto entry = unnests.find(unnest_depth);
      if (entry == unnests.end()) {
        throw InternalException(
          "unnests specified at level %d but none were found", unnest_depth);
      }
      auto& unnest_node = entry->second;
      auto unnest = std::make_unique<LogicalUnnest>(unnest_node.index);
      unnest->expressions = std::move(unnest_node.expressions);
      // visit the unnest expressions
      for (auto& expr : unnest->expressions) {
        PlanSubqueries(expr, root);
      }
      D_ASSERT(!unnest->expressions.empty());
      unnest->AddChild(std::move(root));
      root = std::move(unnest);
    }
  };

  // GROUP BY expressions containing UNNEST must expand rows before aggregation.
  plan_unnests(statement.unnests.GroupBy());

  if (!statement.aggregates.empty() ||
      !statement.groups.group_expressions.empty() || statement.having) {
    if (!statement.groups.group_expressions.empty()) {
      // visit the groups
      for (auto& group : statement.groups.group_expressions) {
        PlanSubqueries(group, root);
      }
    }
    // now visit all aggregate expressions
    for (auto& expr : statement.aggregates) {
      PlanSubqueries(expr, root);
    }
    StageAggregateInputs(*this, statement, root);

    if (!DebugAggregateStateExportVerify(statement, root)) {
      // finally create the aggregate node with the group_index and
      // aggregate_index as obtained from the binder
      auto aggregate = std::make_unique<LogicalAggregate>(
        statement.group_index, statement.aggregate_index,
        std::move(statement.aggregates));
      aggregate->groups = std::move(statement.groups.group_expressions);
      aggregate->groupings_index = statement.groupings_index;
      aggregate->grouping_sets = std::move(statement.groups.grouping_sets);
      aggregate->grouping_functions = std::move(statement.grouping_functions);
      aggregate->AddChild(std::move(root));
      root = std::move(aggregate);
    }
  } else if (!statement.groups.grouping_sets.empty()) {
    // edge case: we have grouping sets but no groups or aggregates
    // this can only happen if we have e.g. select 1 from tbl group by ();
    // just output a dummy scan
    root = std::make_unique<LogicalDummyScan>(statement.group_index);
  }

  if (statement.having) {
    PlanSubqueries(statement.having, root);
    auto having = std::make_unique<LogicalFilter>(std::move(statement.having));

    having->AddChild(std::move(root));
    root = std::move(having);
  }

  if (!statement.windows.empty()) {
    auto win = std::make_unique<LogicalWindow>(statement.window_index);
    win->expressions = std::move(statement.windows);
    // visit the window expressions
    for (auto& expr : win->expressions) {
      PlanSubqueries(expr, root);
    }
    D_ASSERT(!win->expressions.empty());
    win->AddChild(std::move(root));
    root = std::move(win);
  }

  if (statement.qualify) {
    PlanSubqueries(statement.qualify, root);
    auto qualify =
      std::make_unique<LogicalFilter>(std::move(statement.qualify));

    qualify->AddChild(std::move(root));
    root = std::move(qualify);
  }

  plan_unnests(statement.unnests.SelectList());

  for (auto& expr : statement.select_list) {
    PlanSubqueries(expr, root);
  }
  if (statement.lateral_index.IsValid()) {
    root = PlanLateralAliases(statement, std::move(root));
  }

  auto proj = std::make_unique<LogicalProjection>(
    statement.projection_index, std::move(statement.select_list));
  auto& projection = *proj;
  proj->AddChild(std::move(root));
  root = std::move(proj);

  // finish the plan by handling the elements of the QueryNode
  root = VisitQueryNode(statement, std::move(root));

  // add a prune node if necessary
  if (statement.need_prune) {
    D_ASSERT(root);
    std::vector<std::unique_ptr<Expression>> prune_expressions;
    for (idx_t i = 0; i < statement.column_count; i++) {
      prune_expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        projection.expressions[i]->GetReturnType(),
        ColumnBinding(statement.projection_index, ProjectionIndex(i))));
    }
    auto prune = std::make_unique<LogicalProjection>(
      statement.prune_index, std::move(prune_expressions));
    prune->AddChild(std::move(root));
    root = std::move(prune);
  }
  return root;
}

}  // namespace duckdb
