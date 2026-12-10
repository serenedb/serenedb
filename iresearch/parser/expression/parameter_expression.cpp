#include "iresearch/parser/expression/parameter_expression.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/hash.hpp"

namespace duckdb {

ParameterExpression::ParameterExpression()
    : ParsedExpression(ExpressionType::VALUE_PARAMETER, ExpressionClass::PARAMETER) {
}

string ParameterExpression::ToString() const {
	return "$" + identifier;
}

} // namespace duckdb
