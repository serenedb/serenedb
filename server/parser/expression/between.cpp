#include "server/parser/expression/between.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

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
