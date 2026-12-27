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

#include "iresearch/parser/expression/case_expression.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"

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
  auto result = std::unique_ptr<CaseExpression>(new CaseExpression());
  deserializer.ReadPropertyWithDefault<std::vector<CaseCheck>>(
    200, "case_checks", result->case_checks);
  deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    201, "else_expr", result->else_expr);
  deserializer.ReadPropertyWithDefault<std::unique_ptr<ParsedExpression>>(
    16586, "operand", result->operand);
  return std::move(result);
}

}  // namespace duckdb
