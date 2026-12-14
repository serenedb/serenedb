#include "iresearch/parser/expression/parameter_expression.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/hash.hpp"

namespace duckdb {

ParameterExpression::ParameterExpression()
    : ParsedExpression(ExpressionType::VALUE_PARAMETER, ExpressionClass::PARAMETER) {
}

std::string ParameterExpression::ToString() const {
	return absl::StrCat("$", identifier.GetIdentifierName());
}

} // namespace duckdb
