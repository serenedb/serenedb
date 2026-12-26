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

#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/optimizer/rule/ordered_aggregate_optimizer.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalDistinct& op) {
  D_ASSERT(op.children.size() == 1);
  std::reference_wrapper<PhysicalOperator> child = CreatePlan(*op.children[0]);
  auto& distinct_targets = op.distinct_targets;
  D_ASSERT(!distinct_targets.empty());

  auto& types = child.get().GetTypes();
  std::vector<std::unique_ptr<Expression>> groups, aggregates, projections;
  idx_t group_count = distinct_targets.size();
  irs::containers::FlatHashMap<idx_t, idx_t> group_by_references;
  std::vector<LogicalType> aggregate_types;
  // creates one group per distinct_target
  for (idx_t i = 0; i < distinct_targets.size(); i++) {
    auto& target = distinct_targets[i];
    if (target->GetExpressionType() == ExpressionType::BOUND_REF) {
      auto& bound_ref = downCast<BoundReferenceExpression>(*target);
      group_by_references[bound_ref.Index()] = i;
    }
    aggregate_types.push_back(target->GetReturnType());
    groups.push_back(std::move(target));
  }
  bool requires_projection = false;
  if (types.size() != group_count) {
    requires_projection = true;
  }
  // we need to create one aggregate per column in the select_list
  for (idx_t i = 0; i < types.size(); ++i) {
    auto logical_type = types[i];
    // check if we can directly refer to a group, or if we need to push an
    // aggregate with FIRST
    auto entry = group_by_references.find(i);
    if (entry != group_by_references.end()) {
      auto group_index = entry->second;
      // entry is found: can directly refer to a group
      projections.push_back(
        std::make_unique<BoundReferenceExpression>(logical_type, group_index));
      if (group_index != i) {
        // we require a projection only if this group element is out of order
        requires_projection = true;
      }
    } else {
      if (op.distinct_type == DistinctType::DISTINCT && op.order_by) {
        throw InternalException(
          "Entry that is not a group, but not a DISTINCT ON aggregate");
      }
      // entry is not one of the groups: need to push a FIRST aggregate
      auto bound = std::make_unique<BoundReferenceExpression>(logical_type, i);
      std::vector<std::unique_ptr<Expression>> first_children;
      first_children.push_back(std::move(bound));

      FunctionBinder function_binder(context);
      auto first_aggregate = function_binder.BindAggregateFunction(
        GetBuiltinAggregateFunction(context, FirstFun::Name, {logical_type}),
        std::move(first_children), nullptr, AggregateType::NON_DISTINCT);
      first_aggregate->GetOrderBysMutable() =
        op.order_by ? op.order_by->Copy() : nullptr;

      if (Settings::Get<EnableOptimizerSetting>(context)) {
        bool changes_made = false;
        auto new_expr = OrderedAggregateOptimizer::Apply(
          context, *first_aggregate, groups, nullptr, changes_made);
        if (new_expr) {
          D_ASSERT(new_expr->GetReturnType() ==
                   first_aggregate->GetReturnType());
          D_ASSERT(new_expr->GetExpressionType() ==
                   ExpressionType::BOUND_AGGREGATE);
          first_aggregate =
            downCast<BoundAggregateExpression>(std::move(new_expr));
        }
      }
      // add the projection
      projections.push_back(std::make_unique<BoundReferenceExpression>(
        logical_type, group_count + aggregates.size()));
      // push it to the list of aggregates
      aggregate_types.push_back(logical_type);
      aggregates.push_back(std::move(first_aggregate));
      requires_projection = true;
    }
  }

  child = ExtractAggregateExpressions(child, aggregates, groups, nullptr);

  // we add a physical hash aggregation in the plan to select the distinct
  // groups
  auto& group_by = Make<PhysicalHashAggregate>(
    context, aggregate_types, std::move(aggregates), std::move(groups),
    child.get().estimated_cardinality);
  downCast<PhysicalHashAggregate>(group_by).grouped_aggregate_data.group_limit =
    std::move(op.group_limit);
  group_by.children.push_back(child);
  if (!requires_projection) {
    return group_by;
  }

  // we add a physical projection on top of the aggregation to project all
  // members in the select list
  auto& proj = Make<PhysicalProjection>(types, std::move(projections),
                                        group_by.estimated_cardinality);
  proj.children.push_back(group_by);
  return proj;
}

}  // namespace duckdb
