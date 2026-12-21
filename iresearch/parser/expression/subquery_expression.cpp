#include "iresearch/parser/expression/subquery_expression.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/exception.hpp"

namespace duckdb {

SubqueryExpression::SubqueryExpression()
    : ParsedExpression(ExpressionType::SUBQUERY, ExpressionClass::SUBQUERY), subquery_type(SubqueryType::INVALID),
      comparison_type(ExpressionType::INVALID) {
}

std::string SubqueryExpression::ToString() const {
	switch (subquery_type) {
	case SubqueryType::ANY:
		return absl::StrCat("(", child->ToString(), " ", ExpressionTypeToOperator(comparison_type), " ANY(",
		                    subquery->ToString(), "))");
	case SubqueryType::EXISTS:
		return absl::StrCat("EXISTS(", subquery->ToString(), ")");
	case SubqueryType::NOT_EXISTS:
		return absl::StrCat("NOT EXISTS(", subquery->ToString(), ")");
	case SubqueryType::SCALAR:
		return absl::StrCat("(", subquery->ToString(), ")");
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized type for subquery"));
	}
}

} // namespace duckdb
