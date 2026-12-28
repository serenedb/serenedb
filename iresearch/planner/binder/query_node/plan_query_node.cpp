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

#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_set_operation.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static void ReplaceTableIndex(std::unique_ptr<Expression>& expr,
                              TableIndex old_index, TableIndex new_index) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>&) {
      if (colref.Binding().table_index == old_index) {
        colref.BindingMutable().table_index = new_index;
      }
    });
}

static TableIndex RenameOutput(LogicalOperator& root, TableIndex new_index) {
  switch (root.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return std::exchange(downCast<LogicalProjection>(root).table_index,
                           new_index);
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
      return std::exchange(downCast<LogicalSetOperation>(root).table_index,
                           new_index);
    default:
      throw InternalException("DISTINCT is applied to an unexpected operator");
  }
}

std::unique_ptr<LogicalOperator> Binder::PlanDistinct(
  BoundDistinctModifier& distinct, optional_ptr<BoundOrderModifier> order,
  std::unique_ptr<LogicalOperator> root) {
  const auto input_index = GenerateTableIndex();
  const auto result_index = RenameOutput(*root, input_index);
  root->ResolveOperatorTypes();
  const auto input_bindings = root->GetColumnBindings();
  const auto input_types = root->types;

  auto aggregate = std::make_unique<LogicalAggregate>(
    GenerateTableIndex(), GenerateTableIndex(),
    std::vector<std::unique_ptr<Expression>>());
  aggregate->removes_duplicates = true;
  irs::containers::FlatHashMap<idx_t, idx_t> column_groups;
  GroupingSet all_groups;
  for (auto& target : distinct.target_distincts) {
    ReplaceTableIndex(target, result_index, input_index);
    if (target->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
      column_groups[downCast<BoundColumnRefExpression>(*target)
                      .Binding()
                      .column_index.GetIndex()] = aggregate->groups.size();
    }
    all_groups.insert(ProjectionIndex(aggregate->groups.size()));
    aggregate->groups.push_back(std::move(target));
  }
  aggregate->grouping_sets.push_back(std::move(all_groups));

  std::unique_ptr<BoundOrderModifier> first_order;
  if (distinct.distinct_type == DistinctType::DISTINCT_ON && order) {
    first_order = std::make_unique<BoundOrderModifier>();
    for (auto& node : order->orders) {
      first_order->orders.push_back(node.Copy());
      ReplaceTableIndex(first_order->orders.back().expression, result_index,
                        input_index);
    }
  }

  std::vector<std::unique_ptr<Expression>> outputs;
  FunctionBinder function_binder(context);
  for (idx_t column = 0; column < input_types.size(); column++) {
    auto& type = input_types[column];
    const auto group =
      column_groups.find(input_bindings[column].column_index.GetIndex());
    if (group != column_groups.end()) {
      outputs.push_back(std::make_unique<BoundColumnRefExpression>(
        type,
        ColumnBinding(aggregate->group_index, ProjectionIndex(group->second))));
      continue;
    }
    std::vector<std::unique_ptr<Expression>> children;
    children.push_back(
      std::make_unique<BoundColumnRefExpression>(type, input_bindings[column]));
    auto first = function_binder.BindAggregateFunction(
      GetBuiltinAggregateFunction(context, FirstFun::Name, {type}),
      std::move(children), nullptr, AggregateType::NON_DISTINCT);
    first->GetOrderBysMutable() = first_order ? first_order->Copy() : nullptr;
    outputs.push_back(std::make_unique<BoundColumnRefExpression>(
      type, ColumnBinding(aggregate->aggregate_index,
                          ProjectionIndex(aggregate->expressions.size()))));
    aggregate->expressions.push_back(std::move(first));
  }
  aggregate->AddChild(std::move(root));

  auto projection =
    std::make_unique<LogicalProjection>(result_index, std::move(outputs));
  projection->AddChild(std::move(aggregate));
  return projection;
}

std::unique_ptr<LogicalOperator> Binder::VisitQueryNode(
  BoundQueryNode& node, std::unique_ptr<LogicalOperator> root) {
  D_ASSERT(root);
  for (idx_t mod_idx = 0; mod_idx < node.modifiers.size(); mod_idx++) {
    auto& mod = node.modifiers[mod_idx];
    switch (mod->type) {
      case ResultModifierType::DISTINCT_MODIFIER: {
        auto& bound = downCast<BoundDistinctModifier>(*mod);
        if (bound.target_distincts.empty()) {
          break;
        }
        optional_ptr<BoundOrderModifier> order;
        if (mod_idx + 1 < node.modifiers.size() &&
            node.modifiers[mod_idx + 1]->type ==
              ResultModifierType::ORDER_MODIFIER) {
          order = downCast<BoundOrderModifier>(*node.modifiers[mod_idx + 1]);
        }
        root = PlanDistinct(bound, order, std::move(root));
        break;
      }
      case ResultModifierType::ORDER_MODIFIER: {
        auto& bound = downCast<BoundOrderModifier>(*mod);
        auto order = std::make_unique<LogicalOrder>(std::move(bound.orders));
        order->AddChild(std::move(root));
        root = std::move(order);
        break;
      }
      case ResultModifierType::LIMIT_MODIFIER: {
        auto& bound = downCast<BoundLimitModifier>(*mod);
        auto limit = std::make_unique<LogicalLimit>(
          std::move(bound.limit_val), std::move(bound.offset_val));
        limit->AddChild(std::move(root));
        root = std::move(limit);
        break;
      }
      default:
        throw BinderException("Unimplemented modifier type!");
    }
  }
  return root;
}

}  // namespace duckdb
