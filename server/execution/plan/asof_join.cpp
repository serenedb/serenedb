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

#include "server/execution/join/asof_join.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/join/ie_join.hpp"
#include "server/execution/join/nested_loop_join.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/window/streaming_window.hpp"
#include "server/execution/window/window.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/function/window/functions.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

static bool IsAsOfAscending(ExpressionType comparison) {
  return comparison == ExpressionType::COMPARE_GREATERTHANOREQUALTO ||
         comparison == ExpressionType::COMPARE_GREATERTHAN;
}

static bool HasOnlyReferenceChildren(const Expression& aggregate) {
  return absl::c_all_of(
    downCast<BoundAggregateExpression>(aggregate).GetChildren(),
    [](const auto& child) {
      return child->GetExpressionClass() == ExpressionClass::BOUND_REF;
    });
}

optional_ptr<PhysicalOperator> PhysicalPlanGenerator::PlanAsOfLoopJoin(
  LogicalComparisonJoin& op, PhysicalOperator& probe, PhysicalOperator& build,
  const idx_t asof_idx, const idx_t join_cardinality) {
  if ((op.join_type != JoinType::INNER && op.join_type != JoinType::LEFT) ||
      !PhysicalNestedLoopJoin::IsSupported(op.conditions, op.join_type)) {
    return nullptr;
  }
  LogicalComparisonJoin join_op(InverseJoinType(op.join_type));

  // Use the types of the planned children: planning a child can change the
  // types of the logical operator (EXCEPT ALL/INTERSECT ALL append a ROW_NUMBER
  // column to it)
  const auto& probe_types = probe.GetTypes();
  const auto& build_types = build.GetTypes();
  auto& asof = op.conditions[asof_idx];
  const auto& order = asof.GetRHS();
  const auto arg_min_max =
    IsAsOfAscending(asof.GetComparisonType()) ? "arg_max_null" : "arg_min_null";
  const bool project_order =
    order.GetExpressionClass() != ExpressionClass::BOUND_REF;
  const auto order_idx = project_order
                           ? build_types.size()
                           : downCast<BoundReferenceExpression>(order).Index();

  join_op.types.reserve(build_types.size() + project_order +
                        probe_types.size() + 1);
  join_op.types.append_range(build_types);
  if (project_order) {
    join_op.types.emplace_back(order.GetReturnType());
  }
  const auto build_width = join_op.types.size();
  join_op.types.append_range(probe_types);

  // Project pk
  LogicalType pk_type = LogicalType::BIGINT;
  join_op.types.emplace_back(pk_type);

  // Bind the aggregates first so we can abort safely if we can't find one.
  std::vector<LogicalType> aggr_types;
  aggr_types.reserve(op.types.size() + 1);
  aggr_types.emplace_back(pk_type);

  // Wrap all the projected non-pk probe fields in `first` aggregates;
  std::vector<std::unique_ptr<Expression>> aggregates;
  aggregates.reserve(op.types.size());
  for (const auto col :
       PhysicalJoin::FillProjectionMap(probe, op.left_projection_map)) {
    const auto col_idx = build_width + col;
    const auto& col_type = join_op.types[col_idx];
    aggr_types.emplace_back(col_type);

    std::vector<std::unique_ptr<Expression>> aggr_children;
    auto col_ref =
      std::make_unique<BoundReferenceExpression>(col_type, col_idx);
    aggr_children.push_back(std::move(col_ref));

    auto aggr_expr =
      GetBuiltinAggregateFunction(context, FirstFun::Name, {col_type})
        ->Bind(context, std::move(aggr_children));

    D_ASSERT(col_type == aggr_expr->GetReturnType());
    if (!HasOnlyReferenceChildren(*aggr_expr)) {
      return nullptr;
    }
    aggregates.emplace_back(std::move(aggr_expr));
  }

  // Wrap all the projected build fields in `arg_max/min` aggregates using the
  // inequality ordering; We are doing all this first in case we can't find a
  // matching function.
  for (const auto col_idx :
       PhysicalJoin::FillProjectionMap(build, op.right_projection_map)) {
    const auto& col_type = join_op.types[col_idx];
    aggr_types.emplace_back(col_type);

    const auto arg_min_max_function = TryGetBuiltinAggregateFunction(
      context, arg_min_max, {col_type, order.GetReturnType()});
    if (!arg_min_max_function) {
      return nullptr;
    }
    std::vector<std::unique_ptr<Expression>> aggr_children;
    aggr_children.reserve(2);
    aggr_children.emplace_back(
      std::make_unique<BoundReferenceExpression>(col_type, col_idx));
    aggr_children.emplace_back(std::make_unique<BoundReferenceExpression>(
      order.GetReturnType(), order_idx));
    auto aggr_expr =
      arg_min_max_function->Bind(context, std::move(aggr_children));
    D_ASSERT(col_type == aggr_expr->GetReturnType());
    if (!HasOnlyReferenceChildren(*aggr_expr)) {
      return nullptr;
    }
    aggregates.emplace_back(std::move(aggr_expr));
  }

  // Add a synthetic primary integer key to the probe relation using streaming
  // windowing.
  std::vector<std::unique_ptr<Expression>> window_select;

  auto pk =
    GetBuiltinWindowFunction(context, RowNumberFun::Name, {})->Bind(context);
  D_ASSERT(pk->GetReturnType() == pk_type);

  pk->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
  pk->WindowEndMutable() = WindowBoundary::CURRENT_ROW_ROWS;
  pk->SetAlias("row_number");
  window_select.emplace_back(std::move(pk));

  auto window_types = probe.GetTypes();
  window_types.emplace_back(pk_type);

  auto& window = Make<PhysicalStreamingWindow>(
    window_types, std::move(window_select), join_cardinality);
  window.children.emplace_back(probe);

  auto* input = &build;
  if (project_order) {
    std::vector<std::unique_ptr<Expression>> columns;
    columns.reserve(build_width);
    for (const auto& type : build_types) {
      columns.emplace_back(
        std::make_unique<BoundReferenceExpression>(type, columns.size()));
    }
    columns.emplace_back(std::move(asof.RightReference()));
    asof.RightReference() = std::make_unique<BoundReferenceExpression>(
      join_op.types[order_idx], order_idx);
    input = &Make<PhysicalProjection>(
      std::vector<LogicalType>(join_op.types.begin(),
                               join_op.types.begin() + build_width),
      std::move(columns), build.estimated_cardinality);
    input->children.emplace_back(build);
  }
  for (auto& cond : op.conditions) {
    if (cond.IsComparison()) {
      cond.Swap();
      continue;
    }
    ExpressionIterator::EnumerateExpression(
      cond.JoinExpressionReference(), [&](Expression& child) {
        if (child.GetExpressionClass() == ExpressionClass::BOUND_REF) {
          auto& ref = downCast<BoundReferenceExpression>(child);
          const auto idx = ref.Index();
          ref.IndexMutable() = idx < probe_types.size()
                                 ? idx + build_width
                                 : idx - probe_types.size();
        }
      });
  }
  auto& join = Make<PhysicalNestedLoopJoin>(
    join_op, *input, window, std::move(op.conditions), join_op.join_type,
    join_cardinality);

  // Plan an aggregation on the output of the join, grouping by key;
  // TODO: Can we make it perfect?
  // Note that the NLJ produced all fields, but only the projected ones were
  // aggregated
  std::vector<std::unique_ptr<Expression>> groups;
  auto pk_ref = std::make_unique<BoundReferenceExpression>(
    pk_type, join_op.types.size() - 1);
  groups.emplace_back(std::move(pk_ref));

  auto& aggr =
    Make<PhysicalHashAggregate>(context, aggr_types, std::move(aggregates),
                                std::move(groups), join_cardinality);
  aggr.children.emplace_back(join);

  // Project away primary/grouping key
  // The aggregates were generated in the output order of the original ASOF,
  // so we just have to shift away the pk
  std::vector<std::unique_ptr<Expression>> project_list;
  project_list.reserve(op.types.size());
  for (column_t i = 1; i < aggr.GetTypes().size(); ++i) {
    auto col_ref =
      std::make_unique<BoundReferenceExpression>(aggr.GetTypes()[i], i);
    project_list.emplace_back(std::move(col_ref));
  }

  auto& proj = Make<PhysicalProjection>(op.types, std::move(project_list),
                                        join_cardinality);
  proj.children.emplace_back(aggr);
  return proj;
}

static idx_t ValidateAsOfConditions(const LogicalComparisonJoin& op) {
  auto asof_idx = op.conditions.size();
  for (size_t c = 0; c < op.conditions.size(); ++c) {
    const auto& cond = op.conditions[c];
    if (!cond.IsComparison()) {
      continue;
    }
    switch (cond.GetComparisonType()) {
      case ExpressionType::COMPARE_EQUAL:
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        break;
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      case ExpressionType::COMPARE_GREATERTHAN:
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      case ExpressionType::COMPARE_LESSTHAN:
        D_ASSERT(asof_idx == op.conditions.size());
        asof_idx = c;
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Invalid ASOF JOIN comparison"));
    }
  }
  D_ASSERT(asof_idx < op.conditions.size());

  return asof_idx;
}

PhysicalOperator& PhysicalPlanGenerator::PlanAsOfJoin(
  LogicalComparisonJoin& op) {
  // The sorted ASOF operator emits the full left payload in child order.
  // Pruning left projection maps are honored by ExtractPrunedJoinProjection,
  // which wraps the operator in an explicit projection. If we have a predicate
  // and its a "simple" join, then we can just plan a regular join
  switch (op.join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
      for (const auto& cond : op.conditions) {
        if (!cond.IsComparison()) {
          return PhysicalPlanGenerator::PlanComparisonJoin(op);
        }
      }
      break;
    default:
      break;
  }

  // now visit the children
  D_ASSERT(op.children.size() == 2);
  idx_t lhs_cardinality = op.children[0]->EstimateCardinality(context);
  idx_t rhs_cardinality = op.children[1]->EstimateCardinality(context);
  const idx_t join_cardinality = op.EstimateCardinality(context);
  auto& left = CreatePlan(*op.children[0]);
  auto& right = CreatePlan(*op.children[1]);

  // If there is a non-comparison predicate, we have to use NLJ.
  const bool has_predicate = op.HasArbitraryConditions();
  const bool force_asof_join = SDB_FAILURE_ARMED("asof_iejoin");
  if (!force_asof_join || has_predicate) {
    const auto asof_idx = ValidateAsOfConditions(op);
    const idx_t asof_join_threshold =
      Settings::Get<AsofLoopJoinThresholdSetting>(context);
    if (has_predicate || (op.children[0]->has_estimated_cardinality &&
                          lhs_cardinality < asof_join_threshold)) {
      auto result =
        PlanAsOfLoopJoin(op, left, right, asof_idx, join_cardinality);
      if (result) {
        return *result;
      }
      if (has_predicate) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Unsupported ASOF JOIN: the join predicate cannot be "
                  "evaluated together with these join conditions"));
      }
    }

    // The sorted operator always emits the full left input width. A pruning
    // left projection map is applied through a projection above the join
    // instead.
    auto pruned = ExtractPrunedJoinProjection(op, left, right, true, false);
    auto& asof_join =
      downCast<PhysicalAsOfJoin>(Make<PhysicalAsOfJoin>(op, left, right));
    std::vector<column_t> lhs_partition_cols;
    std::vector<column_t> rhs_partition_cols;
    if (!asof_join.lhs_partitions.empty() &&
        HasSingleValuePartitions(context, asof_join.lhs_partitions, left,
                                 lhs_partition_cols) &&
        HasSingleValuePartitions(context, asof_join.rhs_partitions, right,
                                 rhs_partition_cols)) {
      asof_join.partition_infos.reserve(2);
      asof_join.partition_infos.emplace_back(std::move(lhs_partition_cols));
      asof_join.partition_infos.emplace_back(std::move(rhs_partition_cols));
    }
    return RestorePrunedJoinProjection(op, asof_join, std::move(pruned));
  }

  return *PlanAsOfInequalityJoin(op, left, right, lhs_cardinality,
                                 rhs_cardinality);
}

optional_ptr<PhysicalOperator> PhysicalPlanGenerator::PlanAsOfInequalityJoin(
  LogicalComparisonJoin& op, PhysicalOperator& left, PhysicalOperator& right,
  const idx_t lhs_cardinality, const idx_t rhs_cardinality) {
  const auto asof_idx = ValidateAsOfConditions(op);

  // Strip extra column from rhs projections
  auto& right_projection_map = op.right_projection_map;
  if (right_projection_map.empty()) {
    right_projection_map =
      irs::Indexes<ProjectionIndex>(right.GetTypes().size());
  }

  const auto& asof_comp = op.conditions[asof_idx];
  const auto& asof_column = asof_comp.GetRHS();
  const auto comparison = asof_comp.GetComparisonType();
  const bool ascending = IsAsOfAscending(comparison);
  const auto row = RowFun::GetFunction();
  const auto endpoint = [&](const Expression& key) {
    std::vector<std::unique_ptr<Expression>> fields;
    fields.reserve(2);
    fields.emplace_back(
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(!ascending)));
    fields.emplace_back(key.Copy());
    return row.Bind(context, std::move(fields));
  };

  std::vector<std::unique_ptr<Expression>> children;
  children.reserve(3);
  children.emplace_back(endpoint(asof_column));
  const auto end_type = children.front()->GetReturnType();
  children.emplace_back(
    std::make_unique<BoundConstantExpression>(Value::BIGINT(1)));
  std::vector<Value> unbounded;
  unbounded.reserve(2);
  unbounded.emplace_back(Value::BOOLEAN(ascending));
  unbounded.emplace_back(asof_column.GetReturnType());
  children.emplace_back(std::make_unique<BoundConstantExpression>(
    Value::STRUCT(end_type, std::move(unbounded))));

  auto asof_end =
    LeadFun::GetTypedFunction(end_type, 3).Bind(context, std::move(children));
  D_ASSERT(asof_end->GetReturnType() == end_type);
  auto& partitions = asof_end->PartitionsMutable();
  partitions.reserve(op.conditions.size() - 1);
  for (const auto& cond : op.conditions) {
    if (cond.IsEquality()) {
      partitions.emplace_back(cond.GetRHS().Copy());
    }
  }
  asof_end->OrderByMutable().emplace_back(
    ascending ? OrderType::ASCENDING : OrderType::DESCENDING,
    OrderByNullType::NULLS_FIRST, asof_column.Copy());
  asof_end->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
  asof_end->WindowEndMutable() = WindowBoundary::CURRENT_ROW_ROWS;

  std::vector<std::unique_ptr<Expression>> window_select;
  window_select.emplace_back(std::move(asof_end));

  // Copy the types of the planned child instead of mutating the logical
  // operator's types.
  auto window_types = right.GetTypes();
  window_types.emplace_back(end_type);

  auto& window = Make<PhysicalWindow>(window_types, std::move(window_select),
                                      rhs_cardinality);
  window.children.emplace_back(right);

  op.conditions.emplace_back(endpoint(asof_comp.GetLHS()),
                             std::make_unique<BoundReferenceExpression>(
                               end_type, window_types.size() - 1),
                             NegateComparisonExpression(comparison));
  return Make<PhysicalIEJoin>(op, left, window, std::move(op.conditions),
                              op.join_type, lhs_cardinality);
}

}  // namespace duckdb
