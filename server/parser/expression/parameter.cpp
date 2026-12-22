#include "server/parser/expression/parameter.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/types/hash.hpp"

namespace duckdb {

ParameterExpression::ParameterExpression()
    : ParsedExpression(ExpressionType::VALUE_PARAMETER, ExpressionClass::PARAMETER) {
}

std::string ParameterExpression::ToString() const {
	return absl::StrCat("$", identifier.GetIdentifierName());
}

} // namespace duckdb
