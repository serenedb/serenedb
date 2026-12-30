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

#include <memory>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"

namespace duckdb {

CaseExpression::CaseExpression()
  : ParsedExpression(ExpressionType::CASE_EXPR, ExpressionClass::CASE) {}

std::string CaseExpression::ToString() const {
  return ToString<CaseExpression, ParsedExpression>(*this, operand.get());
}

void CaseExpression::Serialize(Serializer& serializer) const {
  ParsedExpression::Serialize(serializer);
  serializer.WritePropertyWithDefault<std::vector<CaseCheck>>(
    200, "case_checks", case_checks);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    201, "else_expr", else_expr);
  serializer.WritePropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    16586, "operand", operand);
}

std::unique_ptr<ParsedExpression> CaseExpression::Deserialize(
  Deserializer& deserializer) {
  auto result = std::make_unique<CaseExpression>();
  deserializer.ReadPropertyWithDefault<std::vector<CaseCheck>>(
    200, "case_checks", result->case_checks);
  deserializer.ReadRequiredProperty<std::unique_ptr<ParsedExpression>>(
    201, "else_expr", result->else_expr);
  deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    16586, "operand", result->operand);
  return std::move(result);
}

}  // namespace duckdb
