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

#include "server/remote/iceberg/function/row_filter.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/optimizer/filter_pushdown/combiner.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder/where.hpp"
#include "server/planner/operator/filter.hpp"

namespace duckdb {

static void ValidateRowFilter(const ParsedExpression& expression) {
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
    case ExpressionClass::CONSTANT:
    case ExpressionClass::CAST:
    case ExpressionClass::COMPARISON:
    case ExpressionClass::CONJUNCTION:
    case ExpressionClass::BETWEEN:
    case ExpressionClass::OPERATOR:
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Iceberg row_filter supports comparisons, Boolean operators, "
                "IN and null checks; subqueries, parameters and function calls "
                "are not supported"));
  }
  ParsedExpressionIterator::EnumerateChildren(
    expression,
    [](const ParsedExpression& child) { ValidateRowFilter(child); });
}

std::unique_ptr<Expression> IcebergRowFilter::Bind(ClientContext& context,
                                                   const std::string& sql,
                                                   const LogicalType& schema) {
  auto expressions = Parser::GetBuiltinParser().ParseExpressionList(sql);
  if (expressions.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Iceberg row_filter requires exactly one Boolean expression"));
  }
  ValidateRowFilter(*expressions[0]);
  auto binder = Binder::CreateBinder(context);
  std::vector<Identifier> names;
  std::vector<LogicalType> types;
  names.reserve(StructType::GetChildTypes(schema).size());
  types.reserve(StructType::GetChildTypes(schema).size());
  for (auto& field : StructType::GetChildTypes(schema)) {
    names.push_back(field.first);
    types.push_back(field.second);
  }
  binder->bind_context.AddGenericBinding(binder->GenerateTableIndex(),
                                         "iceberg_row", names, types);
  WhereBinder expression_binder(*binder, context);
  auto result = expression_binder.Bind(expressions[0]);
  if (!result->IsConsistent()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                    ERR_MSG("Iceberg row_filter must be deterministic"));
  }
  return result;
}

TableFilterSet IcebergRowFilter::TableFilters(
  ClientContext& context, const Expression& expression,
  const std::vector<ColumnIndex>& columns, bool& always_false) {
  FilterCombiner combiner(context);
  always_false = false;
  std::vector<std::unique_ptr<Expression>> predicates;
  predicates.push_back(expression.Copy());
  LogicalFilter::SplitPredicates(predicates);
  for (auto& predicate : predicates) {
    if (combiner.AddFilter(std::move(predicate)) ==
        FilterResult::UNSATISFIABLE) {
      always_false = true;
      return TableFilterSet();
    }
  }
  std::vector<FilterPushdownResult> results;
  TableFilterSet table_filters;
  combiner.GenerateTableScanFilters(table_filters, columns, results);
  return table_filters;
}

}  // namespace duckdb
