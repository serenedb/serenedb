#include "server/parser/expression/positional_reference.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/types/hash.hpp"

namespace duckdb {

PositionalReferenceExpression::PositionalReferenceExpression()
    : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE, ExpressionClass::POSITIONAL_REFERENCE) {
}

PositionalReferenceExpression::PositionalReferenceExpression(idx_t index)
    : ParsedExpression(ExpressionType::POSITIONAL_REFERENCE, ExpressionClass::POSITIONAL_REFERENCE), index(index) {
}

std::string PositionalReferenceExpression::ToString() const {
	return absl::StrCat("#", index);
}

} // namespace duckdb
