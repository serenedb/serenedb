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

#include "server/planner/operator/set_operation.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/join/hash_join.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/set/union.hpp"
#include "server/execution/window/window.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/window/functions.hpp"
#include "server/function/window_function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static std::vector<std::unique_ptr<Expression>>
CreatePartitionedRowNumExpression(ClientContext& client,
                                  std::span<const LogicalType> types) {
  std::vector<std::unique_ptr<Expression>> res;
  auto expr =
    GetBuiltinWindowFunction(client, RowNumberFun::Name, {})->Bind(client);
  expr->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
  expr->WindowEndMutable() = WindowBoundary::UNBOUNDED_FOLLOWING;
  for (idx_t i = 0; i < types.size(); i++) {
    expr->PartitionsMutable().push_back(
      std::make_unique<BoundReferenceExpression>(types[i], i));
    ExpressionBinder::PushCollation(client, expr->PartitionsMutable().back(),
                                    types[i],
                                    CollationType::EQUALITY_COLLATIONS);
  }
  res.push_back(std::move(expr));
  return res;
}

static JoinCondition CreateNotDistinctComparison(ClientContext& context,
                                                 const LogicalType& type,
                                                 idx_t i) {
  auto left = std::make_unique<BoundReferenceExpression>(type, i);
  auto right = std::make_unique<BoundReferenceExpression>(type, i);
  JoinCondition cond(std::move(left), std::move(right),
                     ExpressionType::COMPARE_NOT_DISTINCT_FROM);
  ExpressionBinder::PushCollation(context, cond.LeftReference(), type,
                                  CollationType::EQUALITY_COLLATIONS);
  ExpressionBinder::PushCollation(context, cond.RightReference(), type,
                                  CollationType::EQUALITY_COLLATIONS);

  return cond;
}

static std::vector<LogicalType> GetComparisonTypes(
  ClientContext& context, const LogicalSetOperation& op,
  const std::vector<LogicalType>& left_types,
  const std::vector<LogicalType>& right_types) {
  std::vector<LogicalType> types;
  types.reserve(left_types.size());
  for (idx_t i = 0; i < left_types.size(); i++) {
    auto type =
      LogicalType::ForceMaxLogicalType(context, left_types[i], right_types[i]);
    if (i < op.types.size() && op.types[i].id() == type.id()) {
      type = LogicalType::ForceMaxLogicalType(context, op.types[i], type);
    }
    types.push_back(std::move(type));
  }
  return types;
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalSetOperation& op) {
  ArenaLinkedList<std::reference_wrapper<PhysicalOperator>> children(
    physical_plan->ArenaRef());
  for (auto& child : op.children) {
    children.push_back(CreatePlan(*child));
  }
  auto& first_types = children[0].get().GetTypes();
  for (auto& child : children) {
    if (child.get().GetTypes() != first_types) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Type mismatch for SET OPERATION"));
    }
  }

  optional_ptr<PhysicalOperator> result;
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_UNION:
      // UNION
      result =
        Make<PhysicalUnion>(op.types, std::move(children),
                            op.estimated_cardinality, op.allow_out_of_order);
      break;
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT: {
      if (children.size() != 2) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("EXCEPT / INTERSECT must have exactly two children"));
      }
      auto& left = children[0];
      auto& right = children[1];
      const auto types = GetComparisonTypes(context, op, left.get().GetTypes(),
                                            right.get().GetTypes());
      std::vector<JoinCondition> conditions;
      // create equality condition for all columns
      for (idx_t i = 0; i < types.size(); i++) {
        conditions.push_back(CreateNotDistinctComparison(context, types[i], i));
      }
      // For EXCEPT ALL / INTERSECT ALL we push a window operator with a
      // ROW_NUMBER into the scans and join to get bag semantics.
      if (op.setop_all) {
        std::vector<LogicalType> window_types = types;
        window_types.push_back(LogicalType::BIGINT);

        auto select_list = CreatePartitionedRowNumExpression(context, types);
        auto& left_window =
          Make<PhysicalWindow>(window_types, std::move(select_list),
                               left.get().estimated_cardinality);
        left_window.children.push_back(left);
        left = left_window;

        select_list = CreatePartitionedRowNumExpression(context, types);
        auto& right_window =
          Make<PhysicalWindow>(window_types, std::move(select_list),
                               right.get().estimated_cardinality);
        right_window.children.push_back(right);
        right = right_window;

        // add window expression result to join condition
        conditions.push_back(CreateNotDistinctComparison(
          context, LogicalType::BIGINT, types.size()));
        // join (created below) now includes the row number result column
        op.types.push_back(LogicalType::BIGINT);
      }

      // EXCEPT is ANTI join
      // INTERSECT is SEMI join

      JoinType join_type = op.type == LogicalOperatorType::LOGICAL_EXCEPT
                             ? JoinType::ANTI
                             : JoinType::SEMI;
      result = Make<PhysicalHashJoin>(op, left, right, std::move(conditions),
                                      join_type, op.estimated_cardinality);

      // For EXCEPT ALL / INTERSECT ALL we need to remove the row number column
      // again
      if (op.setop_all) {
        // Restore the logical operator's types: the ROW_NUMBER column is an
        // implementation detail of the physical plan.
        op.types.pop_back();

        std::vector<std::unique_ptr<Expression>> select_list;
        for (idx_t i = 0; i < types.size(); i++) {
          select_list.push_back(
            std::make_unique<BoundReferenceExpression>(types[i], i));
        }
        auto& proj = Make<PhysicalProjection>(types, std::move(select_list),
                                              op.estimated_cardinality);
        proj.children.push_back(*result);
        result = proj;
      }
      break;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unexpected operator type for set operation"));
  }

  // if the ALL specifier is not given, we have to ensure distinct results.
  // Hence, push a GROUP BY ALL
  if (!op.setop_all) {  // no ALL, use distinct semantics
    auto& types = result->GetTypes();
    std::vector<std::unique_ptr<Expression>> groups,
      aggregates /* left empty */;
    for (idx_t i = 0; i < types.size(); i++) {
      groups.push_back(std::make_unique<BoundReferenceExpression>(types[i], i));
    }
    auto& group_by = Make<PhysicalHashAggregate>(
      context, op.types, std::move(aggregates), std::move(groups),
      result->estimated_cardinality);
    group_by.children.push_back(*result);
    result = group_by;
  }

  D_ASSERT(result);
  return *result;
}

}  // namespace duckdb
