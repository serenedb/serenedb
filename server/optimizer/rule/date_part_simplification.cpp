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
#include "iresearch/utils/error/exception.hpp"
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
