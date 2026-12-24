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

#include "iresearch/pg/definition_text.hpp"

#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/utils/static_strings.hpp"

namespace irs::pg {
namespace {

bool IsBuiltin(const duckdb::QualifiedName& name) {
  return name.Schema().empty() ||
         name.Schema() == StaticStrings::kPgCatalogSchema;
}

void WriteAsPostgres(duckdb::FunctionExpression& call) {
  const auto& name = call.FunctionName();
  if (!IsBuiltin(call.GetQualifiedName())) {
    return;
  }
  if (name == "//") {
    call.SetFunctionName("/");
  } else if (name == "trim") {
    call.SetFunctionName("btrim");
  } else if (name == "count_star") {
    call.SetFunctionName("count");
    call.GetArgumentsMutable().emplace_back(
      std::make_unique<duckdb::StarExpression>());
  }
}

void WriteAsPostgres(duckdb::WindowExpression& call) {
  if (IsBuiltin(call.GetQualifiedName()) && call.FunctionName() == "count" &&
      call.GetArguments().empty()) {
    call.GetArgumentsMutable().emplace_back(
      std::make_unique<duckdb::StarExpression>());
  }
}

void WriteAsPostgres(duckdb::ParsedExpression& expression);

void WriteAsPostgres(duckdb::QueryNode& query) {
  duckdb::ParsedExpressionIterator::EnumerateQueryNodeChildren(
    query, [](std::unique_ptr<duckdb::ParsedExpression>& child) {
      WriteAsPostgres(*child);
    });
}

void WriteAsPostgres(duckdb::ParsedExpression& expression) {
  switch (expression.GetExpressionClass()) {
    case duckdb::ExpressionClass::SUBQUERY:
      WriteAsPostgres(
        *expression.Cast<duckdb::SubqueryExpression>().SubqueryMutable()->node);
      break;
    case duckdb::ExpressionClass::FUNCTION:
      WriteAsPostgres(expression.Cast<duckdb::FunctionExpression>());
      break;
    case duckdb::ExpressionClass::WINDOW:
      WriteAsPostgres(expression.Cast<duckdb::WindowExpression>());
      break;
    default:
      break;
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expression,
    [](duckdb::ParsedExpression& child) { WriteAsPostgres(child); });
}

}  // namespace

std::string DefinitionText(std::unique_ptr<duckdb::ParsedExpression> copy) {
  WriteAsPostgres(*copy);
  return copy->ToString();
}

std::string DefinitionText(const duckdb::ParsedExpression& expression) {
  return DefinitionText(expression.Copy());
}

std::string DefinitionText(std::unique_ptr<duckdb::QueryNode> copy) {
  WriteAsPostgres(*copy);
  return copy->ToString();
}

std::string DefinitionText(const duckdb::QueryNode& query) {
  return DefinitionText(query.Copy());
}

std::string DefinitionText(const duckdb::Constraint& constraint) {
  if (constraint.type != duckdb::ConstraintType::CHECK) {
    return constraint.ToString();
  }
  const auto copy = constraint.Copy();
  WriteAsPostgres(*copy->Cast<duckdb::CheckConstraint>().expression);
  return copy->ToString();
}

}  // namespace irs::pg
