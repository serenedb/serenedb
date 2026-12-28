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

#include "server/planner/operator/aggregate.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {

LogicalAggregate::LogicalAggregate(
  TableIndex group_index, TableIndex aggregate_index,
  std::vector<std::unique_ptr<Expression>> select_list)
  : LogicalOperator(LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY,
                    std::move(select_list)),
    distinct_validity(TupleDataValidityType::CAN_HAVE_NULL_VALUES),
    group_index(group_index),
    aggregate_index(aggregate_index) {}

const Expression& LogicalAggregate::GetExpression(ColumnBinding binding) const {
  if (binding.table_index == group_index) {
    return *groups[binding.column_index];
  }
  if (binding.table_index == aggregate_index) {
    return *expressions[binding.column_index];
  }
  if (binding.table_index == groupings_index) {
    throw InternalException(
      "Groupings function does not have an expression defined");
  }
  throw InternalException(
    "LogicalAggregate::GetExpression - incorrect table index");
}

const Expression& LogicalAggregate::GetGroupExpression(
  ProjectionIndex group_col_idx) const {
  return GetExpression(ColumnBinding(group_index, group_col_idx));
}

bool LogicalAggregate::IgnoresDuplicates() const {
  return absl::c_none_of(groups,
                         [](const std::unique_ptr<Expression>& group) {
                           return group->IsVolatile();
                         }) &&
         absl::c_all_of(
           expressions, [](const std::unique_ptr<Expression>& expr) {
             if (expr->GetExpressionClass() !=
                   ExpressionClass::BOUND_AGGREGATE ||
                 expr->IsVolatile()) {
               return false;
             }
             auto& aggregate = downCast<BoundAggregateExpression>(*expr);
             if (aggregate.StateExportMode() ==
                 AggregateStateExportMode::STATE_EXPORT) {
               return false;
             }
             auto& function = aggregate.Function();
             return aggregate.IsDistinct() ||
                    (function.GetDistinctDependent() ==
                       AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT &&
                     function.GetOrderDependent() ==
                       AggregateOrderDependent::NOT_ORDER_DEPENDENT);
           });
}

optional_ptr<const Expression> LogicalAggregate::BoundedInput(
  const ColumnBinding output, const ExpressionType comparison) const {
  if (output.table_index != aggregate_index || expressions.size() != 1 ||
      grouping_sets.size() > 1) {
    return nullptr;
  }
  std::string_view name;
  switch (comparison) {
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      name = MinFun::Name;
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      name = MaxFun::Name;
      break;
    default:
      return nullptr;
  }
  auto& value = downCast<BoundAggregateExpression>(*expressions[0]);
  const auto& type = value.GetReturnType();
  const auto matches = value.Function().GetName() == name &&
                       value.GetChildren().size() == 1 && !value.GetFilter() &&
                       !type.IsNested() && type.id() != LogicalTypeId::VARIANT;
  return matches ? value.GetChildren()[0].get() : nullptr;
}

bool LogicalAggregate::KeepsAnyRow() const {
  return removes_duplicates && grouping_sets.size() <= 1 &&
         absl::c_all_of(
           expressions, [](const std::unique_ptr<Expression>& expr) {
             auto& value = downCast<BoundAggregateExpression>(*expr);
             return value.Function().GetName() == FirstFun::Name &&
                    !value.GetOrderBys();
           });
}

void LogicalAggregate::ResolveTypes() {
  D_ASSERT(groupings_index.IsValid() || grouping_functions.empty());
  for (auto& expr : groups) {
    types.push_back(expr->GetReturnType());
  }
  // get the chunk types from the projection list
  for (auto& expr : expressions) {
    types.push_back(expr->GetReturnType());
  }
  for (idx_t i = 0; i < grouping_functions.size(); i++) {
    types.emplace_back(LogicalType::BIGINT);
  }
}

std::vector<ColumnBinding> LogicalAggregate::GetColumnBindings() {
  D_ASSERT(groupings_index.IsValid() || grouping_functions.empty());
  std::vector<ColumnBinding> result;
  result.reserve(groups.size() + expressions.size() +
                 grouping_functions.size());
  for (auto group_col_idx : ProjectionIndex::GetIndexes(groups.size())) {
    result.emplace_back(group_index, group_col_idx);
  }
  for (auto aggr_col_idx : ProjectionIndex::GetIndexes(expressions.size())) {
    result.emplace_back(aggregate_index, aggr_col_idx);
  }
  for (auto grouping_col_idx :
       ProjectionIndex::GetIndexes(grouping_functions.size())) {
    result.emplace_back(groupings_index, grouping_col_idx);
  }
  return result;
}

InsertionOrderPreservingMap<std::string> LogicalAggregate::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
  result["Expressions"] =
    absl::StrJoin(expressions, "\n", ExpressionNameFormatter());
  SetParamsEstimatedCardinality(result);
  return result;
}

idx_t LogicalAggregate::EstimateCardinality(ClientContext& context) {
  if (groups.empty()) {
    // ungrouped aggregate
    return 1;
  }
  return LogicalOperator::EstimateCardinality(context);
}

std::vector<TableIndex> LogicalAggregate::GetTableIndex() const {
  std::vector<TableIndex> result{group_index, aggregate_index};
  if (groupings_index.IsValid()) {
    result.push_back(groupings_index);
  }
  return result;
}

std::string LogicalAggregate::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", group_index.index,
                        ", #", aggregate_index.index, ", #",
                        groupings_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

}  // namespace duckdb
