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

#include "server/optimizer/rule/date_part_simplification.hpp"

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/function.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

std::unique_ptr<Expression> DatePartSimplificationRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& date_part = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& constant_expr = downCast<BoundConstantExpression>(bindings[1].get());
  const auto& constant = constant_expr.GetValue();

  if (constant.IsNull()) {
    // NULL specifier: return constant NULL
    return std::make_unique<BoundConstantExpression>(
      Value(date_part.GetReturnType()));
  }
  // otherwise check the specifier
  const auto specifier = GetDatePartSpecifier(StringValue::Get(constant));
  switch (specifier) {
    case DatePartSpecifier::ISOYEAR:
    case DatePartSpecifier::ERA:
    case DatePartSpecifier::TIMEZONE:
    case DatePartSpecifier::TIMEZONE_HOUR:
    case DatePartSpecifier::TIMEZONE_MINUTE:
    case DatePartSpecifier::EPOCH:
    case DatePartSpecifier::JULIAN_DAY:
    case DatePartSpecifier::INVALID:
      return nullptr;
    default:
      break;
  }
  // found a replacement function: bind it
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(date_part.GetChildrenMutable()[1]));

  return BindBuiltinScalarExpression(rewriter.context,
                                     DatePartUnaryFunctionName(specifier),
                                     std::move(children));
}

}  // namespace duckdb
