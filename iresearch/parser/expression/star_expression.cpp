#include "iresearch/parser/expression/star_expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

#include "iresearch/common/exception.hpp"

#include "iresearch/common/serializer/serializer.hpp"

namespace duckdb {

StarExpression::StarExpression(Identifier relation_name_p)
    : ParsedExpression(ExpressionType::STAR, ExpressionClass::STAR), relation_name(std::move(relation_name_p)) {
}

std::string StarExpression::ToString() const {
	if (expr) {
		return columns ? absl::StrCat("COLUMNS(", expr->ToString(), ")") : absl::StrCat("(", expr->ToString(), ").*");
	}
	const bool has_relation = !relation_name.empty();
	const bool has_exclude = !exclude_list.empty();
	const bool has_replace = !replace_list.empty();
	const bool has_rename = !rename_list.empty();
	const auto replaces = absl::StrJoin(replace_list, ", ", [](std::string *out, const auto &entry) {
		absl::StrAppend(out, entry.second->ToString(), " AS ", SQLIdentifier::ToString(entry.first));
	});
	const auto renames = absl::StrJoin(rename_list, ", ", [](std::string *out, const auto &entry) {
		absl::StrAppend(out, entry.first.ToString(), " AS ", SQLIdentifier::ToString(entry.second));
	});
	return absl::StrCat(columns ? "COLUMNS(" : "", has_relation ? SQLIdentifier::ToString(relation_name) : "",
	                    has_relation ? ".*" : "*", has_exclude ? " EXCLUDE (" : "",
	                    absl::StrJoin(exclude_list, ", ", ToStringFormatter()), has_exclude ? ")" : "",
	                    has_replace ? " REPLACE (" : "", replaces, has_replace ? ")" : "",
	                    has_rename ? " RENAME (" : "", renames, has_rename ? ")" : "", columns ? ")" : "");
}

bool StarExpression::IsStar(const ParsedExpression &a) {
	if (a.GetExpressionClass() != ExpressionClass::STAR) {
		return false;
	}
	auto &star = a.Cast<StarExpression>();
	return star.columns == false;
}

bool StarExpression::IsColumns(const ParsedExpression &a) {
	if (a.GetExpressionClass() != ExpressionClass::STAR) {
		return false;
	}
	auto &star = a.Cast<StarExpression>();
	return star.columns == true;
}

bool StarExpression::IsColumnsUnpacked(const ParsedExpression &a) {
	if (a.GetExpressionType() != ExpressionType::OPERATOR_UNPACK) {
		return false;
	}
	return true;
}

} // namespace duckdb
