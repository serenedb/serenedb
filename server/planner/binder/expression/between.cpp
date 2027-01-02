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

#include "server/parser/expression/between.hpp"

#include <array>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static std::unique_ptr<Expression> PickOrdered(const Expression& lower,
                                               const Expression& upper,
                                               const Expression& in_order,
                                               const Expression& reversed) {
  auto result = std::make_unique<BoundCaseExpression>(lower.GetReturnType());
  auto& checks = result->CaseChecksMutable();
  checks.push_back(
    {BoundComparisonExpression::Create(
       ExpressionType::COMPARE_LESSTHANOREQUALTO, lower.Copy(), upper.Copy()),
     in_order.Copy()});
  checks.push_back(
    {BoundComparisonExpression::Create(
       ExpressionType::COMPARE_LESSTHANOREQUALTO, upper.Copy(), lower.Copy()),
     reversed.Copy()});
  result->ElseMutable() =
    std::make_unique<BoundConstantExpression>(Value{lower.GetReturnType()});
  return result;
}

BindResult ExpressionBinder::BindExpression(BetweenExpression& expr,
                                            idx_t depth) {
  const bool is_row =
    expr.Input().GetExpressionClass() == ExpressionClass::FUNCTION &&
    downCast<FunctionExpression>(expr.Input()).FunctionName() == "row";
  const bool same_for_all_rows =
    expr.LowerBound().IsScalar() && expr.UpperBound().IsScalar();
  if (expr.Symmetric() && (is_row || expr.LowerBound().HasSubquery() ||
                           expr.UpperBound().HasSubquery())) {
    const auto between = [&](const ParsedExpression& lower,
                             const ParsedExpression& upper) {
      auto range = std::make_unique<BetweenExpression>(
        expr.Input().Copy(), lower.Copy(), upper.Copy());
      range->SetQueryLocation(expr.GetQueryLocation());
      range->scope = expr.scope;
      return range;
    };
    std::unique_ptr<ParsedExpression> ranges =
      std::make_unique<ConjunctionExpression>(
        ExpressionType::CONJUNCTION_OR,
        between(expr.LowerBound(), expr.UpperBound()),
        between(expr.UpperBound(), expr.LowerBound()));
    return Bind(ranges, depth);
  }
  if (is_row) {
    const auto compare = [&](ExpressionType type,
                             const ParsedExpression& bound) {
      auto comparison = std::make_unique<ComparisonExpression>(
        type, expr.Input().Copy(), bound.Copy());
      comparison->SetQueryLocation(expr.GetQueryLocation());
      comparison->scope = expr.scope;
      return comparison;
    };
    std::unique_ptr<ParsedExpression> bounds =
      std::make_unique<ConjunctionExpression>(
        ExpressionType::CONJUNCTION_AND,
        compare(ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                expr.LowerBound()),
        compare(ExpressionType::COMPARE_LESSTHANOREQUALTO, expr.UpperBound()));
    return Bind(bounds, depth);
  }

  // first try to bind the children of the case expression
  std::unique_ptr<irs::pg::SqlErrorData> error;
  std::array sides{BindChild(expr.InputMutable(), depth, error),
                   BindChild(expr.LowerBoundMutable(), depth, error),
                   BindChild(expr.UpperBoundMutable(), depth, error)};
  if (error) {
    return BindResult(std::move(error));
  }
  CompareAsOneType(expr, sides, "BETWEEN");
  auto& [input, lower, upper] = sides;
  if (expr.Symmetric() &&
      (!same_for_all_rows || lower->IsVolatile() || upper->IsVolatile())) {
    const auto pick = [&](const Identifier& function) {
      std::vector<std::unique_ptr<Expression>> bounds;
      bounds.push_back(lower->Copy());
      bounds.push_back(upper->Copy());
      return BindBuiltinScalarExpression(context, function, std::move(bounds));
    };
    auto range =
      BoundBetweenExpression::Create(std::move(input), pick(LeastFun::Name),
                                     pick(GreatestFun::Name), true, true);
    std::vector<std::unique_ptr<Expression>> bounds;
    bounds.push_back(std::move(lower));
    bounds.push_back(std::move(upper));
    return BindResult(BoundComparisonExpression::Create(
      ExpressionType::COMPARE_EQUAL, std::move(range),
      ExpressionRewriter::ConstantOrNull(context, std::move(bounds),
                                         Value::BOOLEAN(true))));
  }
  if (expr.Symmetric()) {
    auto smaller = PickOrdered(*lower, *upper, *lower, *upper);
    upper = PickOrdered(*lower, *upper, *upper, *lower);
    lower = std::move(smaller);
  }

  if (!input->IsVolatile() && !input->HasParameter() && !input->HasSubquery()) {
    // the expression does not have side effects and can be copied: create two
    // comparisons the reason we do this is that individual comparisons are
    // easier to handle in optimizers if both comparisons remain they will be
    // folded together again into a single BETWEEN in the optimizer
    auto left_compare = BoundComparisonExpression::Create(
      ExpressionType::COMPARE_GREATERTHANOREQUALTO, input->Copy(),
      std::move(lower));
    auto right_compare = BoundComparisonExpression::Create(
      ExpressionType::COMPARE_LESSTHANOREQUALTO, std::move(input),
      std::move(upper));
    return BindResult(std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND, std::move(left_compare),
      std::move(right_compare)));
  } else {
    // expression has side effects: we cannot duplicate it
    // create a bound_between directly
    return BindResult(BoundBetweenExpression::Create(
      std::move(input), std::move(lower), std::move(upper), true, true));
  }
}

}  // namespace duckdb
