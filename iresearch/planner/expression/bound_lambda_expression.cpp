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

#include "iresearch/planner/expression/bound_lambda_expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundLambdaExpression::BoundLambdaExpression(
  ExpressionType type_p, LogicalType return_type_p,
  std::shared_ptr<Expression> lambda_expr_p, idx_t parameter_count_p)
  : Expression(type_p, ExpressionClass::BOUND_LAMBDA, std::move(return_type_p)),
    lambda_expr(std::move(lambda_expr_p)),
    parameter_count(parameter_count_p) {}

std::string BoundLambdaExpression::ToString() const {
  if (parameter_names.empty()) {
    // we do not know the parameter names, e.g. for an internally synthesized
    // lambda
    return lambda_expr->ToString();
  }
  return absl::StrCat(
    "lambda ", absl::StrJoin(parameter_names, ", ", IdentifierNameFormatter()),
    ": ", lambda_expr->ToString());
}

bool BoundLambdaExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundLambdaExpression>(other_p);
  return parameter_count == other.parameter_count &&
         (lambda_expr == other.lambda_expr ||
          Expression::Equals(*lambda_expr, *other.lambda_expr)) &&
         Expression::ListEquals(captures, other.captures);
}

absl::HashState BoundLambdaExpression::HashNode(absl::HashState state) const {
  return absl::HashState::combine(Expression::HashNode(std::move(state)),
                                  parameter_count, *lambda_expr, captures);
}

std::unique_ptr<Expression> BoundLambdaExpression::Copy() const {
  auto copy = std::make_unique<BoundLambdaExpression>(
    type, return_type, lambda_expr, parameter_count);
  copy->parameter_names = parameter_names;
  for (auto& capture : captures) {
    copy->captures.push_back(capture->Copy());
  }
  return std::move(copy);
}

}  // namespace duckdb
