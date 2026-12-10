#include "iresearch/parser/expression/positional_reference_expression.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/to_string.hpp"

namespace duckdb {

PositionalReferenceExpression::PositionalReferenceExpression()
    : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE, ExpressionClass::POSITIONAL_REFERENCE) {
}

PositionalReferenceExpression::PositionalReferenceExpression(idx_t index)
    : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE, ExpressionClass::POSITIONAL_REFERENCE), index(index) {
}

string PositionalReferenceExpression::ToString() const {
	return "#" + to_string(index);
}

} // namespace duckdb
