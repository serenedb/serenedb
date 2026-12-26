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

#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundCaseExpression::BoundCaseExpression(LogicalType type)
  : Expression(ExpressionType::CASE_EXPR, ExpressionClass::BOUND_CASE,
               std::move(type)) {}

BoundCaseExpression::BoundCaseExpression(
  std::unique_ptr<Expression> when_expr, std::unique_ptr<Expression> then_expr,
  std::unique_ptr<Expression> else_expr_p)
  : Expression(ExpressionType::CASE_EXPR, ExpressionClass::BOUND_CASE,
               then_expr->GetReturnType()),
    else_expr(std::move(else_expr_p)) {
  BoundCaseCheck check;
  check.when_expr = std::move(when_expr);
  check.then_expr = std::move(then_expr);
  case_checks.push_back(std::move(check));
}

std::string BoundCaseExpression::ToString() const {
  return CaseExpression::ToString<BoundCaseExpression, Expression>(*this);
}

bool BoundCaseExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundCaseExpression>(other_p);
  if (case_checks.size() != other.case_checks.size()) {
    return false;
  }
  for (idx_t i = 0; i < case_checks.size(); i++) {
    if (!Expression::Equals(*case_checks[i].when_expr,
                            *other.case_checks[i].when_expr)) {
      return false;
    }
    if (!Expression::Equals(*case_checks[i].then_expr,
                            *other.case_checks[i].then_expr)) {
      return false;
    }
  }
  if (!Expression::Equals(*else_expr, *other.else_expr)) {
    return false;
  }
  return true;
}

std::unique_ptr<Expression> BoundCaseExpression::Copy() const {
  auto new_case = std::make_unique<BoundCaseExpression>(return_type);
  for (auto& check : case_checks) {
    BoundCaseCheck new_check;
    new_check.when_expr = check.when_expr->Copy();
    new_check.then_expr = check.then_expr->Copy();
    new_case->case_checks.push_back(std::move(new_check));
  }
  new_case->else_expr = else_expr->Copy();

  new_case->CopyProperties(*this);
  return std::move(new_case);
}

}  // namespace duckdb
