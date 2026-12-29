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

#include "server/planner/operator/pivot.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/common_table_expression_info.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter_internal.hpp"

namespace duckdb {

static LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>
ExportPivotDefault(const BoundAggregateExpression& aggregate,
                   const LogicalPlanVerificationPath& path) {
  if (aggregate.Function().GetStability() == FunctionStability::VOLATILE ||
      aggregate.Function().GetErrorMode() ==
        FunctionErrors::CAN_THROW_RUNTIME_ERROR) {
    return LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>::
      Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "pivot_empty_aggregate",
        "A volatile or fallible PIVOT default must be evaluated before query "
        "execution")});
  }
  if (aggregate.StateExportMode() != AggregateStateExportMode::NONE) {
    return LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>::
      Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "pivot_empty_aggregate",
        "The PIVOT default requires an ordinary aggregate invocation")});
  }
  auto copy = aggregate.Copy();
  bool outer_reference = false;
  std::function<void(std::unique_ptr<Expression>&)> replace =
    [&](std::unique_ptr<Expression>& expression) {
      if (expression->GetExpressionClass() ==
          ExpressionClass::BOUND_COLUMN_REF) {
        if (downCast<BoundColumnRefExpression>(*expression).Depth() != 0) {
          outer_reference = true;
          return;
        }
        expression = std::make_unique<BoundConstantExpression>(
          Value(expression->GetReturnType()));
        return;
      }
      ExpressionIterator::EnumerateChildren(*expression, replace);
    };
  replace(copy);
  if (outer_reference) {
    return LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>::
      Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "pivot_empty_aggregate",
        "The PIVOT default contains an unresolved outer reference")});
  }
  auto result = BoundExpressionSQLExporter::ExportAggregateCallAtPath(
    downCast<BoundAggregateExpression>(*copy),
    LogicalPlanSQLExportHelpers::CreateBindingContext({}), path);
  if (result.HasError()) {
    return LogicalPlanVerificationResult<
      std::unique_ptr<ParsedExpression>>::Failure(result);
  }
  return LogicalPlanVerificationResult<
    std::unique_ptr<ParsedExpression>>::Success(std::move(result.GetValue()));
}

static inline bool HasConsistentPivotLayout(const LogicalPivot& pivot) {
  auto& info = pivot.bound_pivot;
  auto aggregate_count = info.aggregates.size();
  if (aggregate_count == 0 || info.group_count > pivot.types.size() ||
      info.types != pivot.types ||
      (info.types.size() - info.group_count) % aggregate_count != 0) {
    return false;
  }
  auto& child_types = pivot.children[0]->types;
  if (child_types.size() != info.group_count + aggregate_count + 1) {
    return false;
  }
  for (idx_t group_idx = 0; group_idx < info.group_count; group_idx++) {
    if (!child_types[group_idx].EqualsIncludingCollation(
          info.types[group_idx])) {
      return false;
    }
  }
  for (idx_t aggregate_idx = 0; aggregate_idx < aggregate_count;
       aggregate_idx++) {
    auto& aggregate = info.aggregates[aggregate_idx];
    auto& list_type = child_types[info.group_count + aggregate_idx];
    if (!aggregate ||
        aggregate->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE ||
        list_type.id() != LogicalTypeId::LIST ||
        !ListType::GetChildType(list_type).EqualsIncludingCollation(
          aggregate->GetReturnType())) {
      return false;
    }
    for (idx_t column = info.group_count + aggregate_idx;
         column < info.types.size(); column += aggregate_count) {
      if (!info.types[column].EqualsIncludingCollation(
            aggregate->GetReturnType())) {
        return false;
      }
    }
  }
  return child_types.back() == LogicalType::LIST(LogicalType::INTEGER);
}

LogicalPlanSQLExportResult LogicalPivot::ToSQL(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path) {
  auto& pivot = *this;
  D_ASSERT(pivot.children.size() == 1);
  D_ASSERT(HasConsistentPivotLayout(pivot));
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(pivot, path);
  if (fields.HasError()) {
    return LogicalPlanSQLExportResult::Failure(fields);
  }
  auto& info = pivot.bound_pivot;
  auto aggregate_count = info.aggregates.size();
  auto target_count =
    (fields.GetValue().size() - info.group_count) / aggregate_count;
  if (target_count == 0) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "pivot_layout", "The PIVOT has no output targets")});
  }

  auto defaults = std::make_unique<SelectNode>();
  defaults->from_table = std::make_unique<EmptyTableRef>();
  defaults->where_clause = ConstantExpression::FromValue(Value::BOOLEAN(false));
  auto defaults_name = export_context.NextRelationAlias();
  for (idx_t aggregate_idx = 0; aggregate_idx < aggregate_count;
       aggregate_idx++) {
    auto& expression = info.aggregates[aggregate_idx];
    auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    auto value = ExportPivotDefault(
      aggregate,
      LogicalPlanSQLExportHelpers::PlanExpressionPath(path, aggregate_idx));
    if (value.HasError()) {
      return LogicalPlanSQLExportResult::Failure(value);
    }
    value.GetValue()->SetAlias(
      LogicalPlanSQLExportHelpers::FieldIdentifier(aggregate_idx));
    defaults->select_list.push_back(std::move(value.GetValue()));
  }
  auto child = export_context.ExportChild(
    *pivot.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
  if (child.HasError()) {
    return LogicalPlanSQLExportResult::Failure(child);
  }
  auto call = [](const char* name, std::unique_ptr<ParsedExpression> first,
                 std::unique_ptr<ParsedExpression> second =
                   nullptr) -> std::unique_ptr<ParsedExpression> {
    std::vector<std::unique_ptr<ParsedExpression>> arguments;
    arguments.push_back(std::move(first));
    if (second) {
      arguments.push_back(std::move(second));
    }
    return FunctionExpression::Builtin(name, std::move(arguments));
  };
  auto select = std::make_unique<SelectNode>();
  for (idx_t group_idx = 0; group_idx < info.group_count; group_idx++) {
    auto expression =
      LogicalPlanSQLExportHelpers::ChildColumn(child.GetValue(), group_idx);
    expression->SetAlias(
      LogicalPlanSQLExportHelpers::FieldIdentifier(group_idx));
    select->select_list.push_back(std::move(expression));
  }
  for (idx_t target_idx = 0; target_idx < target_count; target_idx++) {
    std::vector<std::unique_ptr<ParsedExpression>> positions;
    positions.push_back(LogicalPlanSQLExportHelpers::ChildColumn(
      child.GetValue(), info.group_count + aggregate_count));
    std::vector<std::unique_ptr<ParsedExpression>> operands;
    operands.push_back(
      call("list_position",
           FunctionExpression::Builtin("list_reverse", std::move(positions),
                                       sdb::catalog::Kind::Function),
           ConstantExpression::FromValue(
             Value::INTEGER(NumericCast<int32_t>(target_idx)))));
    const auto position =
      FunctionExpression::OfOperator("-", std::move(operands));
    for (idx_t aggregate_idx = 0; aggregate_idx < aggregate_count;
         aggregate_idx++) {
      CaseCheck check;
      check.when_expr = std::make_unique<OperatorExpression>(
        ExpressionType::OPERATOR_IS_NULL, position->Copy());
      check.then_expr = std::make_unique<ColumnRefExpression>(
        LogicalPlanSQLExportHelpers::FieldIdentifier(aggregate_idx),
        defaults_name);
      auto expression = std::make_unique<CaseExpression>();
      expression->CaseChecksMutable().push_back(std::move(check));
      expression->ElseMutable() =
        call("list_extract",
             LogicalPlanSQLExportHelpers::ChildColumn(
               child.GetValue(), info.group_count + aggregate_idx),
             position->Copy());
      expression->SetAlias(LogicalPlanSQLExportHelpers::FieldIdentifier(
        select->select_list.size()));
      select->select_list.push_back(std::move(expression));
    }
  }
  auto source = std::make_unique<BaseTableRef>(defaults_name);
  source->alias = defaults_name;
  auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
  join->left =
    LogicalPlanSQLExportHelpers::CreateSubquery(std::move(child.GetValue()));
  join->right = std::move(source);
  select->from_table = std::move(join);
  auto default_info = std::make_unique<CommonTableExpressionInfo>();
  default_info->query_node = std::move(defaults);
  default_info->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
  select->cte_map.map.insert(defaults_name, std::move(default_info));
  std::vector<FunctionArgument> row;
  for (idx_t i = 0; i < select->select_list.size(); i++) {
    row.emplace_back(LogicalPlanSQLExportHelpers::FieldIdentifier(i),
                     std::move(select->select_list[i]));
  }
  auto packed_row = FunctionExpression::Builtin("struct_pack", std::move(row));
  select->select_list.clear();
  return export_context.ExportRow(std::move(select), std::move(packed_row),
                                  std::move(fields.GetValue()));
}

}  // namespace duckdb
