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

#include "server/parser/expression/cast.hpp"

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/parser/expression/constant.hpp"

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
  deserializer.ReadRequiredProperty<std::unique_ptr<ParsedExpression>>(
    200, "child", result->child);
  deserializer.ReadPropertyWithDefault<bool>(202, "try_cast", result->try_cast);
  auto type_expression =
    deserializer.ReadRequiredProperty<std::unique_ptr<ParsedExpression>>(
      203, "type_expr");
  result->cast_type = deserializer.CastProperty<TypeExpression>(
    "type_expr", std::move(type_expression));
  return std::move(result);
}

}  // namespace duckdb
