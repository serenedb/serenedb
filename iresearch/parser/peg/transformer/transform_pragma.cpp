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

#include <absl/strings/str_cat.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::unique_ptr<ParsedExpression> NameAsText(
  std::unique_ptr<ParsedExpression> value) {
  if (value->GetExpressionType() != ExpressionType::COLUMN_REF) {
    return value;
  }
  const auto& name = value->Cast<ColumnRefExpression>();
  return ConstantExpression::String(
    name.IsQualified() ? name.ToString()
                       : name.GetColumnName().GetIdentifierName());
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformPragmaStatement(
  PEGTransformer& transformer,
  std::unique_ptr<SQLStatement> pragma_assign_or_function) {
  return pragma_assign_or_function;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformPragmaAssign(
  PEGTransformer& transformer, const Identifier& setting_name,
  std::vector<std::unique_ptr<ParsedExpression>> variable_list) {
  if (variable_list.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("PRAGMA statement with assignment should contain "
                            "exactly one parameter"));
  }
  if (transformer.options.context) {
    transformer.options.context.get_mutable()->WarnUser(
      absl::StrCat("PRAGMA ", setting_name, " = ... is deprecated, use SET ",
                   setting_name, " = ... instead"),
      ERRCODE_WARNING_DEPRECATED_FEATURE);
  }
  return std::make_unique<SetVariableStatement>(
    setting_name, NameAsText(std::move(variable_list.front())),
    SetScope::AUTOMATIC);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformPragmaFunction(
  PEGTransformer& transformer, const Identifier& pragma_name,
  std::optional<std::vector<std::unique_ptr<ParsedExpression>>>
    pragma_parameters) {
  auto result = std::make_unique<PragmaStatement>();
  auto& info = *result->info;
  info.name = pragma_name;
  if (!pragma_parameters) {
    return result;
  }
  for (auto& parameter : *pragma_parameters) {
    if (parameter->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
      info.parameters.push_back(NameAsText(std::move(parameter)));
      continue;
    }
    auto& comparison = parameter->Cast<ComparisonExpression>();
    if (comparison.Left().GetExpressionType() != ExpressionType::COLUMN_REF) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Named parameter requires a column reference on the LHS"));
    }
    info.named_parameters.emplace(
      comparison.Left().Cast<ColumnRefExpression>().GetColumnName(),
      std::move(comparison.RightMutable()));
  }
  return result;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformPragmaParameters(
  PEGTransformer& transformer,
  std::vector<std::unique_ptr<ParsedExpression>> expression) {
  return expression;
}

}  // namespace duckdb
