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

#include "server/parser/expression/case.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/resolved_cast.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/invoke.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindExpression(CaseExpression& expr, idx_t depth) {
  // first try to bind the children of the case expression
  std::unique_ptr<irs::pg::SqlErrorData> error;
  std::unique_ptr<Expression> operand;
  if (expr.Operand()) {
    operand = BindChild(expr.OperandMutable(), depth, error);
  }
  std::vector<BoundCaseCheck> checks;
  checks.reserve(expr.CaseChecksMutable().size());
  for (auto& check : expr.CaseChecksMutable()) {
    auto when_expr = BindChild(check.when_expr, depth, error);
    auto then_expr = BindChild(check.then_expr, depth, error);
    checks.emplace_back(std::move(when_expr), std::move(then_expr));
  }
  auto else_expr = BindChild(expr.ElseMutable(), depth, error);
  if (error) {
    return BindResult(std::move(error));
  }
  // the children have been successfully resolved
  // figure out the result type of the CASE expression
  auto return_type = ExpressionBinder::GetExpressionReturnType(*else_expr);
  for (auto& check : checks) {
    auto then_type =
      ExpressionBinder::GetExpressionReturnType(*check.then_expr);
    if (!LogicalType::TryGetMaxLogicalType(context, return_type, then_type,
                                           return_type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("Cannot mix values of type ", return_type.ToString(), " and ",
                then_type.ToString(),
                " in CASE expression - an explicit cast is required"),
        CURSOR_POS(expr.GetQueryLocation()));
    }
  }

  // bind all the individual components of the CASE statement
  for (auto& check : checks) {
    if (!operand) {
      CastToResolvedType(binder, check.when_expr, LogicalType::BOOLEAN);
    }
    CastToResolvedType(binder, check.then_expr, return_type);
  }
  CastToResolvedType(binder, else_expr, return_type);
  auto result = std::make_unique<BoundCaseExpression>(std::move(return_type));
  result->CaseChecksMutable() = std::move(checks);
  result->ElseMutable() = std::move(else_expr);
  if (!operand) {
    return BindResult(std::move(result));
  }
  return BindResult(
    ComputeOnce(context, std::move(operand), [&](const Expression& value) {
      for (auto& check : result->CaseChecksMutable()) {
        auto tested = value.Copy();
        [[maybe_unused]] const auto prepared = PrepareComparison(
          ExpressionType::COMPARE_EQUAL, tested, check.when_expr, error);
        D_ASSERT(prepared);
        check.when_expr = BoundComparisonExpression::Create(
          ExpressionType::COMPARE_EQUAL, std::move(tested),
          std::move(check.when_expr));
      }
      return std::move(result);
    }));
}

}  // namespace duckdb
