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

#include "iresearch/parser/expression/cast_expression.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CastExpression::CastExpression(std::unique_ptr<TypeExpression> target,
                               std::unique_ptr<ParsedExpression> child_p,
                               bool try_cast_p)
  : ParsedExpression(ExpressionType::OPERATOR_CAST, ExpressionClass::CAST),
    try_cast(try_cast_p),
    cast_type(std::move(target)) {
  D_ASSERT(child_p);
  D_ASSERT(cast_type);
  this->child = std::move(child_p);
}

CastExpression::CastExpression(const LogicalType& target,
                               std::unique_ptr<ParsedExpression> child_p,
                               bool try_cast_p)
  : CastExpression(TypeExpression::FromLogicalType(target), std::move(child_p),
                   try_cast_p) {}

CastExpression::CastExpression()
  : ParsedExpression(ExpressionType::OPERATOR_CAST, ExpressionClass::CAST) {}

std::string CastExpression::ToString() const {
  return ToString<CastExpression, ParsedExpression>(*this);
}

void CastExpression::Serialize(Serializer& serializer) const {
  ParsedExpression::Serialize(serializer);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    200, "child", child);
  serializer.WritePropertyWithDefault<bool>(202, "try_cast", try_cast);
  serializer.WritePropertyWithDefault<std::unique_ptr<TypeExpression>>(
    203, "type_expr", cast_type);
}

std::unique_ptr<ParsedExpression> CastExpression::Deserialize(
  Deserializer& deserializer) {
  auto result = std::unique_ptr<CastExpression>(new CastExpression());
  deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    200, "child", result->child);
  deserializer.ReadPropertyWithDefault<bool>(202, "try_cast", result->try_cast);
  auto type_expression =
    deserializer
      .ReadPropertyWithExplicitDefault<std::unique_ptr<ParsedExpression>>(
        203, "type_expr", nullptr);
  result->cast_type =
    irs::utils::downCast<TypeExpression>(std::move(type_expression));
  return std::move(result);
}

}  // namespace duckdb
