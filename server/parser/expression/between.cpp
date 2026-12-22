#include "iresearch/parser/expression/between_expression.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"

namespace duckdb {

BetweenExpression::BetweenExpression(std::unique_ptr<ParsedExpression> input_p, std::unique_ptr<ParsedExpression> lower_p,
                                     std::unique_ptr<ParsedExpression> upper_p)
    : ParsedExpression(ExpressionType::COMPARE_BETWEEN, ExpressionClass::BETWEEN), input(std::move(input_p)),
      lower(std::move(lower_p)), upper(std::move(upper_p)) {
}

BetweenExpression::BetweenExpression() : BetweenExpression(nullptr, nullptr, nullptr) {
}

std::string BetweenExpression::ToString() const {
	return ToString<ParsedExpression>(Input(), LowerBound(), UpperBound());
}

} // namespace duckdb
