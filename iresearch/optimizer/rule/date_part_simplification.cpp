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

#include "iresearch/optimizer/rule/date_part_simplification.hpp"

#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/optimizer/matcher/type_matcher.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

DatePartSimplificationRule::DatePartSimplificationRule(
  ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  auto func = std::make_unique<FunctionExpressionMatcher>();
  func->function = std::make_unique<SpecificFunctionMatcher>("date_part");
  auto specifier = std::make_unique<ConstantExpressionMatcher>();
  // only the single-part overload is simplified - the struct overload takes a
  // constant LIST of part names
  specifier->type = std::make_unique<SpecificTypeMatcher>(LogicalType::VARCHAR);
  func->matchers.push_back(std::move(specifier));
  func->matchers.push_back(std::make_unique<ExpressionMatcher>());
  func->policy = SetMatcher::Policy::ORDERED;
  root = std::move(func);
}

std::unique_ptr<Expression> DatePartSimplificationRule::Apply(
  LogicalOperator& op,
  std::span<const std::reference_wrapper<Expression>> bindings,
  bool& changes_made, bool is_root) {
  auto& date_part = downCast<BoundFunctionExpression>(bindings[0].get());
  auto& constant_expr = downCast<BoundConstantExpression>(bindings[1].get());
  const auto& constant = constant_expr.GetValue();

  if (constant.IsNull()) {
    // NULL specifier: return constant NULL
    return std::make_unique<BoundConstantExpression>(
      Value(date_part.GetReturnType()));
  }
  // otherwise check the specifier
  auto specifier = GetDatePartSpecifier(StringValue::Get(constant));
  Identifier new_function_name;
  switch (specifier) {
    case DatePartSpecifier::YEAR:
      new_function_name = "year";
      break;
    case DatePartSpecifier::MONTH:
      new_function_name = "month";
      break;
    case DatePartSpecifier::DAY:
      new_function_name = "day";
      break;
    case DatePartSpecifier::DECADE:
      new_function_name = "decade";
      break;
    case DatePartSpecifier::CENTURY:
      new_function_name = "century";
      break;
    case DatePartSpecifier::MILLENNIUM:
      new_function_name = "millennium";
      break;
    case DatePartSpecifier::QUARTER:
      new_function_name = "quarter";
      break;
    case DatePartSpecifier::WEEK:
      new_function_name = "week";
      break;
    case DatePartSpecifier::YEARWEEK:
      new_function_name = "yearweek";
      break;
    case DatePartSpecifier::DOW:
      new_function_name = "dayofweek";
      break;
    case DatePartSpecifier::ISODOW:
      new_function_name = "isodow";
      break;
    case DatePartSpecifier::DOY:
      new_function_name = "dayofyear";
      break;
    case DatePartSpecifier::MICROSECONDS:
      new_function_name = "microsecond";
      break;
    case DatePartSpecifier::MILLISECONDS:
      new_function_name = "millisecond";
      break;
    case DatePartSpecifier::SECOND:
      new_function_name = "second";
      break;
    case DatePartSpecifier::MINUTE:
      new_function_name = "minute";
      break;
    case DatePartSpecifier::HOUR:
      new_function_name = "hour";
      break;
    default:
      return nullptr;
  }
  // found a replacement function: bind it
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(date_part.GetChildrenMutable()[1]));

  return BindBuiltinScalarExpression(rewriter.context, new_function_name,
                                     std::move(children));
}

}  // namespace duckdb
