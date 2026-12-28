////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/planner/expression/subquery_value.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

void ReturnValue(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reference(args.data[0]);
}

std::unique_ptr<FunctionData> BindValue(BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  function.SetReturnType(input.GetArguments()[0]->GetReturnType());
  return std::make_unique<VariableReturnBindData>(function.GetReturnType());
}

std::unique_ptr<BaseStatistics> KeepStatistics(ClientContext&,
                                               FunctionStatisticsInput& input) {
  return input.child_stats[0].ToUnique();
}

std::string PrintValue(FunctionToStringInput& input) {
  return input.GetChild(0).ToString();
}

ScalarFunction CreateFunction(const LogicalType& type) {
  ScalarFunction function(SubqueryValueFun::Name, {}, type, ReturnValue);
  function.GetSignature().AddParameter("arg", type);
  function.SetBindCallback(BindValue);
  function.SetStatisticsCallback(KeepStatistics);
  function.SetToStringCallback(PrintValue);
  function.SetErrorMode(FunctionErrors::HIDES_ARGUMENT_ERRORS);
  return function;
}

void CollectTables(const Expression& expr,
                   const SubqueryValue::table_set_t& subqueries,
                   SubqueryValue::table_set_t& tables) {
  if (SubqueryValue::IsValue(expr)) {
    SubqueryValue::table_set_t read;
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
      CollectTables(child, subqueries, read);
    });
    auto table = absl::c_find_if(
      read, [&](const TableIndex index) { return subqueries.contains(index); });
    if (table == read.end()) {
      table = read.begin();
    }
    if (table != read.end()) {
      tables.insert(*table);
    }
    return;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& column = downCast<BoundColumnRefExpression>(expr);
    if (column.Depth() == 0) {
      tables.insert(column.Binding().table_index);
    }
    return;
  }
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    CollectTables(child, subqueries, tables);
  });
}

}  // namespace

ScalarFunction SubqueryValueFun::GetFunction() {
  return CreateFunction(LogicalType::ANY);
}

bool SubqueryValue::IsValue(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
         downCast<BoundFunctionExpression>(expr).Function().GetErrorMode() ==
           FunctionErrors::HIDES_ARGUMENT_ERRORS;
}

std::unique_ptr<Expression> SubqueryValue::Wrap(
  std::unique_ptr<Expression> expr) {
  const auto type = expr->GetReturnType();
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(expr));
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(CreateFunction(type)), std::move(arguments),
    std::make_unique<VariableReturnBindData>(type));
}

std::unique_ptr<Expression> SubqueryValue::Unwrap(Expression& expr) {
  D_ASSERT(IsValue(expr));
  return std::move(
    downCast<BoundFunctionExpression>(expr).GetChildrenMutable()[0]);
}

void SubqueryValue::Visit(
  const Expression& expr,
  absl::FunctionRef<void(const Expression& value)> callback) {
  if (IsValue(expr)) {
    callback(expr);
  }
  ExpressionIterator::EnumerateChildren(
    expr, [&](const Expression& child) { Visit(child, callback); });
}

bool SubqueryValue::ReadsSeveralTables(const Expression& expr,
                                       const table_set_t& subqueries) {
  table_set_t tables;
  CollectTables(expr, subqueries, tables);
  return tables.size() > 1;
}

}  // namespace duckdb
