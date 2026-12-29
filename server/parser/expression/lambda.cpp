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

#include "server/parser/expression/lambda.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/parsed_expression_iterator.hpp"

namespace duckdb {
namespace {

const ColumnRefExpression& LambdaParameter(const ParsedExpression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF ||
      downCast<ColumnRefExpression>(expr).IsQualified()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Invalid lambda parameters! Parameters must be unqualified "
              "comma-separated names like x or x, y."));
  }
  return downCast<ColumnRefExpression>(expr);
}

void RenameReferences(ParsedExpression& expr,
                      std::vector<identifier_set_t>& parameters,
                      const Identifier& from, const Identifier& to) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      auto& column = downCast<ColumnRefExpression>(expr);
      if (column.resolved) {
        return;
      }
      auto& name = column.ColumnNamesMutable().front();
      if (const auto* parameter =
            LambdaExpression::FindParameter(parameters, name);
          parameter && *parameter == from) {
        name = to;
      }
      return;
    }
    case ExpressionClass::LAMBDA: {
      auto& lambda = downCast<LambdaExpression>(expr);
      auto names = lambda.ParameterNames();
      if (names.contains(from)) {
        return;
      }
      parameters.push_back(std::move(names));
      RenameReferences(*lambda.RightMutable(), parameters, from, to);
      parameters.pop_back();
      return;
    }
    default:
      break;
  }
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](ParsedExpression& child) {
      RenameReferences(child, parameters, from, to);
    });
}

}  // namespace

LambdaExpression::LambdaExpression()
  : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA) {}

LambdaExpression::LambdaExpression(std::vector<std::string> named_parameters_p,
                                   std::unique_ptr<ParsedExpression> expr)
  : ParsedExpression(ExpressionType::LAMBDA, ExpressionClass::LAMBDA),
    expr(std::move(expr)) {
  if (named_parameters_p.size() == 1) {
    lhs = std::make_unique<ColumnRefExpression>(
      Identifier(named_parameters_p.back()));
    return;
  }
  // Create a dummy row function and insert the children.
  std::vector<std::unique_ptr<ParsedExpression>> children;
  for (const auto& name : named_parameters_p) {
    auto child = std::make_unique<ColumnRefExpression>(Identifier(name));
    children.push_back(std::move(child));
  }
  lhs = FunctionExpression::Builtin("row", std::move(children));
}

std::vector<std::reference_wrapper<const ColumnRefExpression>>
LambdaExpression::ExtractColumnRefExpressions() const {
  std::vector<std::reference_wrapper<const ColumnRefExpression>> column_refs;
  if (Left().GetExpressionClass() == ExpressionClass::FUNCTION &&
      downCast<FunctionExpression>(Left()).FunctionName() == "row") {
    for (auto& child : downCast<FunctionExpression>(Left()).GetArguments()) {
      column_refs.emplace_back(LambdaParameter(child.GetExpression()));
    }
  }
  if (column_refs.empty()) {
    column_refs.emplace_back(LambdaParameter(Left()));
  }
  return column_refs;
}

identifier_set_t LambdaExpression::ParameterNames() const {
  identifier_set_t names;
  for (auto& column_ref : ExtractColumnRefExpressions()) {
    names.insert(column_ref.get().GetColumnName());
  }
  return names;
}

void LambdaExpression::RenameParameter(const Identifier& from,
                                       const Identifier& to) {
  std::vector parameters{ParameterNames()};
  RenameReferences(*expr, parameters, from, to);
  RenameReferences(*lhs, parameters, from, to);
}

bool LambdaExpression::IsLambdaParameter(
  const std::vector<identifier_set_t>& lambda_params,
  const ColumnRefExpression& column) {
  return !column.resolved &&
         IsLambdaParameter(lambda_params, column.ColumnNames().front());
}

bool LambdaExpression::IsLambdaParameter(
  const std::vector<identifier_set_t>& lambda_params,
  const Identifier& parameter_name) {
  return FindParameter(lambda_params, parameter_name) != nullptr;
}

const Identifier* LambdaExpression::FindParameter(
  const std::vector<identifier_set_t>& lambda_params,
  const Identifier& written) {
  const Identifier* in_other_case = nullptr;
  for (const auto& level : std::views::reverse(lambda_params)) {
    if (const auto exact = level.find(written); exact != level.end()) {
      return &*exact;
    }
    for (const auto& name : level) {
      if (!in_other_case && absl::EqualsIgnoreCase(name, written)) {
        in_other_case = &name;
      }
    }
  }
  return in_other_case;
}

std::string LambdaExpression::ToString() const {
  return absl::StrCat(
    "(lambda ",
    absl::StrJoin(
      ExtractColumnRefExpressions(), ", ",
      [](std::string* out,
         const std::reference_wrapper<const ColumnRefExpression>& column_ref) {
        out->append(column_ref.get().ToString());
      }),
    ": ", Right().ToString(), ")");
}

}  // namespace duckdb
