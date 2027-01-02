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

#include "server/planner/expression/case.hpp"

#include "iresearch/utils/meta/copy_of.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/case.hpp"

namespace duckdb {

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
  return case_checks == other.case_checks &&
         else_expr->Equals(*other.else_expr);
}

std::unique_ptr<Expression> BoundCaseExpression::Copy() const {
  auto new_case = std::make_unique<BoundCaseExpression>(return_type);
  new_case->case_checks = irs::utils::CopyOf(case_checks);
  new_case->else_expr = else_expr->Copy();
  new_case->CopyProperties(*this);
  return std::move(new_case);
}

}  // namespace duckdb
