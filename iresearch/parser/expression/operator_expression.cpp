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

#include "iresearch/parser/expression/operator_expression.hpp"

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

OperatorExpression::OperatorExpression()
  : ParsedExpression(ExpressionType::INVALID, ExpressionClass::OPERATOR) {}

OperatorExpression::OperatorExpression(ExpressionType type,
                                       std::unique_ptr<ParsedExpression> left,
                                       std::unique_ptr<ParsedExpression> right)
  : ParsedExpression(type, ExpressionClass::OPERATOR) {
  if (left) {
    children.push_back(std::move(left));
  }
  if (right) {
    children.push_back(std::move(right));
  }
}

OperatorExpression::OperatorExpression(
  ExpressionType type, std::vector<std::unique_ptr<ParsedExpression>> children)
  : ParsedExpression(type, ExpressionClass::OPERATOR),
    children(std::move(children)) {}

std::string OperatorExpression::ToString() const {
  if (GetExpressionType() != ExpressionType::STRUCT_EXTRACT) {
    return ToString<OperatorExpression>(*this);
  }
  const auto& field = *children[1];
  if (field.GetExpressionClass() == ExpressionClass::CONSTANT) {
    if (const auto& literal = downCast<ConstantExpression>(field).GetLiteral();
        literal.kind == LiteralKind::STRING) {
      return absl::StrCat("(", children[0]->ToString(), ").",
                          SQLIdentifier::ToString(literal.text));
    }
  }
  return absl::StrCat("struct_extract(", children[0]->ToString(), ", ",
                      field.ToString(), ")");
}

void OperatorExpression::VerifyChildCount(
  const Deserializer& deserializer) const {
  const auto type = GetExpressionType();
  const auto count = children.size();
  const auto expected = [&] {
    switch (type) {
      case ExpressionType::COMPARE_IN:
      case ExpressionType::COMPARE_NOT_IN:
        return count >= 1;
      case ExpressionType::OPERATOR_NOT:
      case ExpressionType::OPERATOR_IS_NULL:
      case ExpressionType::OPERATOR_IS_NOT_NULL:
      case ExpressionType::OPERATOR_UNPACK:
      case ExpressionType::OPERATOR_TRY:
        return count == 1;
      case ExpressionType::ARROW:
      case ExpressionType::ARRAY_EXTRACT:
      case ExpressionType::OPERATOR_NULLIF:
      case ExpressionType::STRUCT_EXTRACT:
        return count == 2;
      case ExpressionType::ARRAY_SLICE:
        return count == 3 || count == 4;
      case ExpressionType::ARRAY_CONSTRUCTOR:
      case ExpressionType::GROUPING_FUNCTION:
      case ExpressionType::OPERATOR_COALESCE:
        return true;
      default:
        deserializer.ThrowInvalid(absl::StrCat("An operator can't be of type ",
                                               magic_enum::enum_name(type)));
    }
  }();
  if (!expected) {
    deserializer.ThrowInvalid(absl::StrCat("Operator ",
                                           ExpressionTypeToString(type),
                                           " can't have ", count, " operands"));
  }
}

std::unique_ptr<ParsedExpression> OperatorExpression::EmptySliceBound() {
  return std::make_unique<FunctionExpression>(
    "list_value", std::vector<std::unique_ptr<ParsedExpression>>());
}

}  // namespace duckdb
