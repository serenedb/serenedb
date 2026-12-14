#include "iresearch/parser/expression/collate_expression.hpp"
#include "iresearch/common/exception.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

CollateExpression::CollateExpression(std::string collation_p, std::unique_ptr<ParsedExpression> child)
    : ParsedExpression(ExpressionType::COLLATE, ExpressionClass::COLLATE), collation(std::move(collation_p)) {
	D_ASSERT(child);
	this->child = std::move(child);
}

CollateExpression::CollateExpression() : ParsedExpression(ExpressionType::COLLATE, ExpressionClass::COLLATE) {
}

std::string CollateExpression::ToString() const {
	return absl::StrCat(child->ToString(), " COLLATE ", SQLIdentifier::ToString(collation));
}

} // namespace duckdb
