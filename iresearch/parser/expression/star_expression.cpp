#include "iresearch/parser/expression/star_expression.hpp"

#include "iresearch/common/sql_identifier.hpp"

#include "iresearch/common/exception.hpp"

#include "iresearch/common/serializer/serializer.hpp"

namespace duckdb {

StarExpression::StarExpression(Identifier relation_name_p)
    : ParsedExpression(ExpressionType::STAR, ExpressionClass::STAR), relation_name(std::move(relation_name_p)) {
}

string StarExpression::ToString() const {
	string result;
	if (expr) {
		result += columns ? "COLUMNS(" + expr->ToString() + ")" : "(" + expr->ToString() + ").*";
		return result;
	}
	if (columns) {
		result += "COLUMNS(";
	}
	result += relation_name.empty() ? "*" : SQLIdentifier(relation_name) + ".*";
	if (!exclude_list.empty()) {
		result += " EXCLUDE (";
		result += StringUtil::Join(exclude_list, ", ", [](const auto &entry) { return entry.ToString(); });
		result += ")";
	}
	if (!replace_list.empty()) {
		result += " REPLACE (";
		result += StringUtil::Join(replace_list, ", ", [](const auto &entry) {
			return entry.second->ToString() + " AS " + SQLIdentifier(entry.first);
		});
		result += ")";
	}
	if (!rename_list.empty()) {
		result += " RENAME (";
		result += StringUtil::Join(rename_list, ", ", [](const auto &entry) {
			return entry.first.ToString() + " AS " + SQLIdentifier(entry.second);
		});
		result += ")";
	}
	if (columns) {
		result += ")";
	}
	return result;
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
