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

#include "iresearch/parser/expression/constant_expression.hpp"

#include "iresearch/common/types/value.hpp"

namespace duckdb {

static_assert(sizeof(ConstantExpression) == 80);

ConstantExpression::ConstantExpression()
  : ParsedExpression(ExpressionType::VALUE_CONSTANT,
                     ExpressionClass::CONSTANT) {}

ConstantExpression::ConstantExpression(Literal literal_p)
  : ParsedExpression(ExpressionType::VALUE_CONSTANT, ExpressionClass::CONSTANT),
    literal(std::move(literal_p)) {}

std::string ConstantExpression::ToString() const { return literal.ToString(); }

}  // namespace duckdb
