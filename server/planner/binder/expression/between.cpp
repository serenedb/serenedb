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
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/between.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

BindResult ExpressionBinder::BindExpression(BetweenExpression& expr,
                                            idx_t depth) {
  if (expr.Input().GetExpressionClass() == ExpressionClass::FUNCTION &&
      downCast<FunctionExpression>(expr.Input()).FunctionName() == "row") {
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
