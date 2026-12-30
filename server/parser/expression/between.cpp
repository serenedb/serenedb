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

#include "server/parser/expression/between.hpp"

#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"

namespace duckdb {

BetweenExpression::BetweenExpression(std::unique_ptr<ParsedExpression> input_p,
                                     std::unique_ptr<ParsedExpression> lower_p,
                                     std::unique_ptr<ParsedExpression> upper_p,
                                     bool symmetric_p)
  : ParsedExpression(ExpressionType::COMPARE_BETWEEN, ExpressionClass::BETWEEN),
    input(std::move(input_p)),
    lower(std::move(lower_p)),
    upper(std::move(upper_p)),
    symmetric(symmetric_p) {}

BetweenExpression::BetweenExpression()
  : BetweenExpression(nullptr, nullptr, nullptr) {}

std::string BetweenExpression::ToString() const {
  return ToString<ParsedExpression>(Input(), LowerBound(), UpperBound(),
                                    symmetric);
}

}  // namespace duckdb
