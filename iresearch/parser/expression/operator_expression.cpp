#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

OperatorExpression::OperatorExpression() : ParsedExpression(ExpressionType::INVALID, ExpressionClass::OPERATOR) {
}

OperatorExpression::OperatorExpression(ExpressionType type, std::unique_ptr<ParsedExpression> left,
                                       std::unique_ptr<ParsedExpression> right)
    : ParsedExpression(type, ExpressionClass::OPERATOR) {
	if (left) {
		children.push_back(std::move(left));
	}
	if (right) {
		children.push_back(std::move(right));
	}
}

OperatorExpression::OperatorExpression(ExpressionType type, std::vector<std::unique_ptr<ParsedExpression>> children)
    : ParsedExpression(type, ExpressionClass::OPERATOR), children(std::move(children)) {
}

std::string OperatorExpression::ToString() const {
	return ToString<OperatorExpression>(*this);
}

void OperatorExpression::VerifyChildCount() const {
	if (GetExpressionType() == ExpressionType::ARROW && children.size() != 2) {
		throw SerializationException("The -> operator must have two operands");
	}
}

std::unique_ptr<ParsedExpression> OperatorExpression::EmptySliceBound() {
	return std::make_unique<FunctionExpression>("list_value", std::vector<std::unique_ptr<ParsedExpression>>());
}

} // namespace duckdb
