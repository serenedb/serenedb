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

#include "iresearch/planner/macro_arguments.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/keyword_reference.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"

namespace duckdb {
namespace {

bool FindsColumns(ExpressionBinder& caller, ParsedExpression& argument,
                  std::vector<identifier_set_t>& lambda_params) {
  switch (argument.GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return true;
    case ExpressionClass::COLUMN_REF: {
      auto& column = argument.Cast<ColumnRefExpression>();
      return caller.BindsAnywhere(column) || column.MacroParameter().IsValid() ||
             IsKeyword(column) ||
             LambdaExpression::IsLambdaParameter(lambda_params,
                                                 column.ColumnNames().front()) ||
             caller.ResolveColumn(column, caller.SearchOrder(0), false).found;
    }
    case ExpressionClass::LAMBDA:
      lambda_params.push_back(
        argument.Cast<LambdaExpression>().ParameterNames());
      break;
    default:
      break;
  }
  bool found = true;
  ParsedExpressionIterator::EnumerateChildren(
    argument, [&](ParsedExpression& child) {
      found = found && FindsColumns(caller, child, lambda_params);
    });
  if (argument.GetExpressionClass() == ExpressionClass::LAMBDA) {
    lambda_params.pop_back();
  }
  return found;
}

}  // namespace

bool FindsColumns(ExpressionBinder& caller, ParsedExpression& argument) {
  std::vector<identifier_set_t> lambda_params;
  return FindsColumns(caller, argument, lambda_params);
}

bool NeedCaller(
  ExpressionBinder& caller, const BodyScope& body,
  const std::vector<std::unique_ptr<ParsedExpression>>& arguments) {
  if (caller.BindAnywhere(arguments)) {
    return false;
  }
  const bool is_plain = &body == caller.GetBinder().Scope().runs_in;
  return !is_plain || absl::c_all_of(arguments, [&](const auto& argument) {
    return FindsColumns(caller, *argument);
  });
}

}  // namespace duckdb
