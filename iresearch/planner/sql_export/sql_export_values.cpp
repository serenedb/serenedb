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
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/function/scalar/compressed_materialization_utils.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/bound_expression_sql_exporter.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_plan_sql_exporter.hpp"
#include "iresearch/planner/operator/logical_column_data_get.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_expression_get.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_top_n.hpp"
#include "iresearch/planner/sql_export/logical_plan_sql_exporter_internal.hpp"
#include "iresearch/planner/sql_export_helpers.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//! Whether the expression is volatile or can throw, ignoring compressed
//! materialization wrappers
static bool IsEffectfulSemanticExpression(const Expression& expression) {
  if (auto wrapped = CMUtils::GetWrappedInput(expression)) {
    return IsEffectfulSemanticExpression(*wrapped);
  }
  bool effectful = false;
  ExpressionIterator::EnumerateChildren(
    expression, [&](const Expression& child) {
      effectful = effectful || IsEffectfulSemanticExpression(child);
    });
  if (effectful) {
    return true;
  }
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION: {
      auto& bound_function = downCast<BoundFunctionExpression>(expression);
      auto& function = bound_function.Function();
      if (function.GetStability() == FunctionStability::VOLATILE ||
          function.GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR) {
        return true;
      }
      if (!function.HasBindLambdaCallback()) {
        return false;
      }
      auto lambda = downCast<LambdaFunctionData>(*bound_function.BindInfo())
                      .GetLambdaExpression();
      return lambda && (lambda->IsVolatile() || lambda->CanThrow());
    }
    case ExpressionClass::BOUND_AGGREGATE:
      return downCast<BoundAggregateExpression>(expression)
               .Function()
               .GetStability() == FunctionStability::VOLATILE;
    case ExpressionClass::BOUND_WINDOW: {
      auto& window = downCast<BoundWindowExpression>(expression);
      auto stability = window.AggregateFunction()
                         ? window.AggregateFunction()->GetStability()
                         : window.WindowFunction()->GetStability();
      return stability == FunctionStability::VOLATILE;
    }
    case ExpressionClass::BOUND_SUBQUERY: {
      auto& plan =
        downCast<BoundSubqueryExpression>(expression).Subquery().plan;
      return plan && plan->HasVolatileExpressions();
    }
    default:
      return false;
  }
}

static bool HasEffectfulExpressionSubtree(const LogicalOperator& op) {
  for (auto& expression : LogicalPlanSQLExportHelpers::CollectExpressions(op)) {
    if (IsEffectfulSemanticExpression(expression.get())) {
      return true;
    }
  }
  for (auto& child : op.children) {
    if (HasEffectfulExpressionSubtree(*child)) {
      return true;
    }
  }
  return false;
}

static bool OrderDistinguishesValues(ClientContext& context,
                                     const LogicalType& type) {
  auto default_collation = Settings::Get<DefaultCollationSetting>(context);
  return !TypeVisitor::Contains(type, [&](const LogicalType& child) {
    if (child.IsIntegral()) {
      return false;
    }
    switch (child.id()) {
      case LogicalTypeId::BOOLEAN:
      case LogicalTypeId::DECIMAL:
      case LogicalTypeId::DATE:
      case LogicalTypeId::TIME:
      case LogicalTypeId::TIMESTAMP:
      case LogicalTypeId::TIMESTAMP_SEC:
      case LogicalTypeId::TIMESTAMP_MS:
      case LogicalTypeId::TIMESTAMP_NS:
      case LogicalTypeId::TIMESTAMP_TZ:
      case LogicalTypeId::BLOB:
      case LogicalTypeId::BIT:
      case LogicalTypeId::UUID:
      case LogicalTypeId::ENUM:
      case LogicalTypeId::LIST:
      case LogicalTypeId::ARRAY:
      case LogicalTypeId::STRUCT:
      case LogicalTypeId::MAP:
        return false;
      case LogicalTypeId::VARCHAR:
        return !StringType::GetCollation(child).empty() ||
               !default_collation.empty();
      default:
        return true;
    }
  });
}

static bool OrdersAllFields(ClientContext& context,
                            const std::vector<BoundOrderByNode>& orders,
                            LogicalOperator& op) {
  auto bindings = op.GetColumnBindings();
  for (idx_t i = 0; i < bindings.size(); i++) {
    if (!OrderDistinguishesValues(context, op.types[i])) {
      return false;
    }
    bool found = false;
    for (auto& order : orders) {
      if (order.expression->GetExpressionClass() ==
            ExpressionClass::BOUND_COLUMN_REF &&
          downCast<BoundColumnRefExpression>(*order.expression).Binding() ==
            bindings[i]) {
        found = true;
        break;
      }
    }
    if (!found) {
      return false;
    }
  }
  return true;
}

static bool HasChunkSensitiveConsumer(ClientContext& context,
                                      LogicalOperator& op,
                                      bool order_required = false) {
  if (LogicalPlanSQLExportHelpers::HasEffectfulExpressions(op)) {
    return true;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
      if (order_required ||
          downCast<LogicalJoin>(op).join_type == JoinType::SINGLE) {
        return true;
      }
      break;
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
    case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
      if (order_required) {
        return true;
      }
      break;
    case LogicalOperatorType::LOGICAL_LIMIT:
      order_required = true;
      break;
    case LogicalOperatorType::LOGICAL_TOP_N:
      order_required =
        !OrdersAllFields(context, downCast<LogicalTopN>(op).orders, op);
      break;
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      if (OrdersAllFields(context, downCast<LogicalOrder>(op).orders, op)) {
        order_required = false;
      }
      break;
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      for (auto& expression : op.expressions) {
        auto& aggregate = downCast<BoundAggregateExpression>(*expression);
        if (aggregate.Function().GetName() != FirstFun::Name) {
          return true;
        }
        order_required = true;
      }
      break;
    case LogicalOperatorType::LOGICAL_GET:
      if (!op.children.empty()) {
        return true;
      }
      break;
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_CHUNK_GET:
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      break;
    default:
      return true;
  }
  for (auto& child : op.children) {
    if (HasChunkSensitiveConsumer(context, *child, order_required)) {
      return true;
    }
  }
  return false;
}

LogicalPlanSQLExportResult LogicalColumnDataGet::ToSQL(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path) {
  auto& get = *this;
  D_ASSERT(get.children.empty() && get.collection);
  if (!get.collection.is_owned()) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::UnsupportedSource(
        path, LogicalPlanSQLExportHelpers::LogicalSourceIdentity(),
        "borrowed_chunk_collection")});
  }
  if (get.collection->Count() == 0) {
    LogicalEmptyResult empty(get.types, get.GetColumnBindings());
    empty.ResolveOperatorTypes();
    return empty.ToSQL(export_context, path);
  }
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(get, path);
  if (fields.HasError()) {
    return LogicalPlanSQLExportResult::Failure(fields);
  }
  auto values = std::make_unique<ExpressionListRef>();
  values->alias = export_context.NextRelationAlias();
  values->expected_types = get.types;
  for (idx_t i = 0; i < fields.GetValue().size(); i++) {
    values->expected_names.push_back(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i));
  }
  idx_t remaining = get.collection->Count();
  bool repacked = false;
  for (auto& chunk : get.collection->Chunks(get.GetColumnIds())) {
    repacked |=
      chunk.size() != std::min<idx_t>(remaining, STANDARD_VECTOR_SIZE);
    remaining -= chunk.size();
    for (idx_t row = 0; row < chunk.size(); row++) {
      std::vector<std::unique_ptr<ParsedExpression>> exported_row;
      if (chunk.ColumnCount() == 0) {
        exported_row.push_back(
          std::make_unique<ConstantExpression>(Literal::Null()));
      } else {
        for (idx_t column = 0; column < chunk.ColumnCount(); column++) {
          auto value = BoundExpressionSQLExporter::Export(
            BoundConstantExpression(chunk.GetValue(column, row)), {});
          if (value.HasError()) {
            return LogicalPlanSQLExportResult::Failure(
              {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
                path, "chunk_value",
                "The materialized value cannot be represented in SQL")});
          }
          exported_row.push_back(std::move(value.GetValue()));
        }
      }
      values->values.push_back(std::move(exported_row));
    }
  }
  if (repacked &&
      HasChunkSensitiveConsumer(export_context.GetClientContext(),
                                export_context.Ancestors().front().get())) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "chunk_consumer_evaluation",
        "SQL cannot retain source chunks for an effectful consumer")});
  }
  auto select = std::make_unique<SelectNode>();
  for (idx_t i = 0; i < fields.GetValue().size(); i++) {
    select->select_list.push_back(std::make_unique<ColumnRefExpression>(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i), values->alias));
  }
  select->from_table = std::move(values);
  return LogicalPlanSQLExportResult::Success(
    {std::move(select), std::move(fields.GetValue())});
}

LogicalPlanSQLExportResult LogicalExpressionGet::ToSQL(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path) {
  auto& get = *this;
  D_ASSERT(get.children.size() == 1 && get.children[0]);
  D_ASSERT(!get.expressions.empty() && !get.expressions[0].empty());
#ifdef D_ASSERT_IS_ENABLED
  auto column_count = get.expressions[0].size();
  D_ASSERT(get.expr_types.size() == column_count);
  for (auto& row : get.expressions) {
    D_ASSERT(row.size() == column_count);
    for (idx_t i = 0; i < column_count; i++) {
      D_ASSERT(row[i] && row[i]->GetReturnType() == get.expr_types[i]);
    }
  }
#endif
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(get, path);
  if (fields.HasError()) {
    return LogicalPlanSQLExportResult::Failure(fields);
  }
  if (get.children[0]->type != LogicalOperatorType::LOGICAL_DUMMY_SCAN) {
    return ExportSQLInput(export_context, path, std::move(fields.GetValue()));
  }

  auto values = std::make_unique<ExpressionListRef>();
  values->alias = export_context.NextRelationAlias();
  values->expected_types = get.expr_types;
  for (idx_t i = 0; i < fields.GetValue().size(); i++) {
    values->expected_names.push_back(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i));
  }
  BoundExpressionSQLExportContext expression_context;
  auto expressions = LogicalPlanSQLExportHelpers::CollectExpressions(get);
  idx_t expression_ordinal = 0;
  for (auto& row : get.expressions) {
    std::vector<std::unique_ptr<ParsedExpression>> exported_row;
    for (idx_t column_index = 0; column_index < row.size(); column_index++) {
      auto expression = export_context.ExportExpression(
        get, expressions, expression_ordinal++, expression_context, path);
      if (expression.HasError()) {
        return LogicalPlanSQLExportResult::Failure(expression);
      }
      exported_row.push_back(std::move(expression.GetValue()));
    }
    values->values.push_back(std::move(exported_row));
  }
  auto values_alias = values->alias;
  auto select = std::make_unique<SelectNode>();
  for (idx_t i = 0; i < fields.GetValue().size(); i++) {
    auto expression = std::make_unique<ColumnRefExpression>(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i), values_alias);
    select->select_list.push_back(std::move(expression));
  }
  select->from_table = std::move(values);
  LogicalPlanSQLExportRelation relation{std::move(select),
                                        std::move(fields.GetValue())};
  return LogicalPlanSQLExportResult::Success(std::move(relation));
}

LogicalPlanSQLExportResult LogicalExpressionGet::ExportSQLInput(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path,
  std::vector<LogicalPlanSQLExportField> fields) {
  auto& get = *this;
  if (HasEffectfulExpressionSubtree(get)) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "values_expression_evaluation",
        "VALUES with input requires nonvolatile, nonthrowing expressions")});
  }
  auto child = export_context.ExportChild(
    *get.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
  if (child.HasError()) {
    return LogicalPlanSQLExportResult::Failure(child);
  }
  auto expression_context =
    LogicalPlanSQLExportHelpers::CreateBindingContext({child.GetValue()});
  auto expressions = LogicalPlanSQLExportHelpers::CollectExpressions(get);
  auto select = std::make_unique<SelectNode>();
  select->from_table =
    LogicalPlanSQLExportHelpers::CreateSubquery(std::move(child.GetValue()));

  auto row_alias = export_context.NextRelationAlias();
  auto cases = std::make_unique<CaseExpression>();
  auto rows = std::make_unique<ExpressionListRef>();
  rows->alias = row_alias;
  rows->expected_names.push_back(
    LogicalPlanSQLExportHelpers::FieldIdentifier(0));
  rows->expected_types.push_back(LogicalType::BIGINT);
  for (idx_t row = 0; row < get.expressions.size(); row++) {
    // Keep all expressions of a VALUES row in one evaluation group.
    std::vector<FunctionArgument> arguments;
    for (idx_t column = 0; column < fields.size(); column++) {
      auto expression = export_context.ExportExpression(
        get, expressions, row * fields.size() + column, expression_context,
        path);
      if (expression.HasError()) {
        return LogicalPlanSQLExportResult::Failure(expression);
      }
      arguments.emplace_back(
        LogicalPlanSQLExportHelpers::FieldIdentifier(column),
        std::move(expression.GetValue()));
    }
    auto value =
      FunctionExpression::Builtin("struct_pack", std::move(arguments));
    if (row + 1 == get.expressions.size()) {
      cases->ElseMutable() = std::move(value);
    } else {
      CaseCheck check;
      check.when_expr = std::make_unique<ComparisonExpression>(
        ExpressionType::COMPARE_EQUAL,
        std::make_unique<ColumnRefExpression>(
          LogicalPlanSQLExportHelpers::FieldIdentifier(0), row_alias),
        ConstantExpression::FromValue(Value::BIGINT(int64_t(row))));
      check.then_expr = std::move(value);
      cases->CaseChecksMutable().push_back(std::move(check));
    }
    std::vector<std::unique_ptr<ParsedExpression>> ordinal;
    ordinal.push_back(
      ConstantExpression::FromValue(Value::BIGINT(int64_t(row))));
    rows->values.push_back(std::move(ordinal));
  }
  std::unique_ptr<ParsedExpression> value;
  if (get.expressions.size() == 1) {
    value = std::move(cases->ElseMutable());
  } else {
    auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
    join->left = std::move(select->from_table);
    join->right = std::move(rows);
    select->from_table = std::move(join);
    value = std::move(cases);
  }
  return export_context.ExportRow(std::move(select), std::move(value),
                                  std::move(fields));
}

LogicalPlanSQLExportResult LogicalPlanSQLExportContext::ExportRow(
  std::unique_ptr<SelectNode> select, std::unique_ptr<ParsedExpression> value,
  std::vector<LogicalPlanSQLExportField> fields) {
  // Keep row evaluation below consumers that can filter or limit emitted rows.
  std::vector<std::unique_ptr<ParsedExpression>> list_arguments;
  list_arguments.push_back(std::move(value));
  auto list =
    FunctionExpression::Builtin("list_value", std::move(list_arguments));
  std::vector<std::unique_ptr<ParsedExpression>> unnest_arguments;
  unnest_arguments.push_back(std::move(list));
  auto unnest = std::make_unique<FunctionExpression>(
    Identifier("unnest"), std::move(unnest_arguments));
  unnest->SetAlias(LogicalPlanSQLExportHelpers::FieldIdentifier(0));
  select->select_list.push_back(std::move(unnest));

  auto statement = std::make_unique<SelectStatement>();
  statement->node = std::move(select);
  auto packed_alias = NextRelationAlias();
  auto packed =
    std::make_unique<SubqueryRef>(std::move(statement), packed_alias);
  packed->column_name_alias.push_back(
    LogicalPlanSQLExportHelpers::FieldIdentifier(0));
  select = std::make_unique<SelectNode>();
  select->from_table = std::move(packed);
  for (idx_t column = 0; column < fields.size(); column++) {
    auto value = std::make_unique<OperatorExpression>(
      ExpressionType::STRUCT_EXTRACT,
      std::make_unique<ColumnRefExpression>(
        LogicalPlanSQLExportHelpers::FieldIdentifier(0), packed_alias),
      ConstantExpression::FromValue(
        Value(LogicalPlanSQLExportHelpers::FieldIdentifier(column)
                .GetIdentifierName())));
    value->SetAlias(LogicalPlanSQLExportHelpers::FieldIdentifier(column));
    select->select_list.push_back(std::move(value));
  }
  return LogicalPlanSQLExportResult::Success(
    {std::move(select), std::move(fields)});
}

static LogicalPlanSQLExportResult ExportConstantSource(
  LogicalOperator& op, bool has_rows, const LogicalPlanVerificationPath& path) {
  D_ASSERT(op.children.empty() && op.expressions.empty());
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(op, path);
  if (fields.HasError()) {
    return LogicalPlanSQLExportResult::Failure(fields);
  }
  auto select = std::make_unique<SelectNode>();
  select->from_table = std::make_unique<EmptyTableRef>();
  for (idx_t i = 0; i < fields.GetValue().size(); i++) {
    auto expression = LogicalPlanSQLExportHelpers::ExportTypedNull(
      fields.GetValue()[i].type, path);
    if (expression.HasError()) {
      return LogicalPlanSQLExportResult::Failure(expression);
    }
    expression.GetValue()->SetAlias(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i));
    select->select_list.push_back(std::move(expression.GetValue()));
  }
  if (!has_rows) {
    select->where_clause = ConstantExpression::FromValue(Value::BOOLEAN(false));
  }
  return LogicalPlanSQLExportResult::Success(
    {std::move(select), std::move(fields.GetValue())});
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
LogicalDummyScan::ToSQL(LogicalPlanSQLExportContext& context,
                        const LogicalPlanVerificationPath& path) {
  return ExportConstantSource(*this, true, path);
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
LogicalEmptyResult::ToSQL(LogicalPlanSQLExportContext& context,
                          const LogicalPlanVerificationPath& path) {
  return ExportConstantSource(*this, false, path);
}

}  // namespace duckdb
