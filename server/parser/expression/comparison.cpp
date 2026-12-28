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

#include "server/parser/expression/comparison.hpp"

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/comparison.hpp"

namespace duckdb {

bool ComparisonExpression::IsRowConstructor(
  const ParsedExpression& expression) {
  std::reference_wrapper<const ParsedExpression> current = expression;
  while (current.get().GetExpressionClass() == ExpressionClass::CAST) {
    current = downCast<CastExpression>(current.get()).Child();
  }
  return current.get().GetExpressionClass() == ExpressionClass::FUNCTION &&
         downCast<FunctionExpression>(current.get()).FunctionName() == "row";
}

ExpressionType ComparisonExpression::ValueComparison(
  ExpressionType type, const ParsedExpression& left,
  const ParsedExpression& right) {
  if ((type != ExpressionType::COMPARE_EQUAL &&
       type != ExpressionType::COMPARE_NOTEQUAL) ||
      !IsRowConstructor(left) || !IsRowConstructor(right)) {
    return type;
  }
  return type == ExpressionType::COMPARE_EQUAL
           ? ExpressionType::COMPARE_NOT_DISTINCT_FROM
           : ExpressionType::COMPARE_DISTINCT_FROM;
}

ComparisonExpression::ComparisonExpression()
  : ParsedExpression(ExpressionType::INVALID, ExpressionClass::COMPARISON) {}

ComparisonExpression::ComparisonExpression(ExpressionType type)
  : ParsedExpression(type, ExpressionClass::COMPARISON) {}

ComparisonExpression::ComparisonExpression(
  ExpressionType type, std::unique_ptr<ParsedExpression> left,
  std::unique_ptr<ParsedExpression> right)
  : ParsedExpression(type, ExpressionClass::COMPARISON),
    left(std::move(left)),
    right(std::move(right)) {}

std::string ComparisonExpression::ToString() const {
  return ToString<ParsedExpression>(type, Left(), Right());
}

void ComparisonExpression::VerifyType(const Deserializer& deserializer) const {
  if (!BoundComparisonExpression::IsComparison(type)) {
    deserializer.ThrowInvalid(absl::StrCat("A comparison can't be of type ",
                                           magic_enum::enum_name(type)));
  }
}

}  // namespace duckdb
