#include "iresearch/parser/expression/default_expression.hpp"

namespace duckdb {

DefaultExpression::DefaultExpression() : ParsedExpression(ExpressionType::VALUE_DEFAULT, ExpressionClass::DEFAULT) {
}

std::string DefaultExpression::ToString() const {
	return "DEFAULT";
}

} // namespace duckdb
