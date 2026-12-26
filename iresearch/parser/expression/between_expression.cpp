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

#include "iresearch/parser/expression/between_expression.hpp"

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"

namespace duckdb {

BetweenExpression::BetweenExpression(std::unique_ptr<ParsedExpression> input_p,
                                     std::unique_ptr<ParsedExpression> lower_p,
                                     std::unique_ptr<ParsedExpression> upper_p)
  : ParsedExpression(ExpressionType::COMPARE_BETWEEN, ExpressionClass::BETWEEN),
    input(std::move(input_p)),
    lower(std::move(lower_p)),
    upper(std::move(upper_p)) {}

BetweenExpression::BetweenExpression()
  : BetweenExpression(nullptr, nullptr, nullptr) {}

std::string BetweenExpression::ToString() const {
  return ToString<ParsedExpression>(Input(), LowerBound(), UpperBound());
}

}  // namespace duckdb
