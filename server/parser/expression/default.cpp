#include "server/parser/expression/default.hpp"

namespace duckdb {

DefaultExpression::DefaultExpression() : ParsedExpression(ExpressionType::VALUE_DEFAULT, ExpressionClass::DEFAULT) {
}

std::string DefaultExpression::ToString() const {
	return "DEFAULT";
}

} // namespace duckdb
