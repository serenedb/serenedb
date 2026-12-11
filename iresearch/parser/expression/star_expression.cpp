#include "iresearch/parser/expression/star_expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"

#include "iresearch/common/exception.hpp"

#include "iresearch/common/serializer/serializer.hpp"

namespace duckdb {

StarExpression::StarExpression(Identifier relation_name_p)
    : ParsedExpression(ExpressionType::STAR, ExpressionClass::STAR), relation_name(std::move(relation_name_p)) {
}

string StarExpression::ToString() const {
	if (expr) {
		return columns ? absl::StrCat("COLUMNS(", expr->ToString(), ")") : absl::StrCat("(", expr->ToString(), ").*");
	}
	const bool has_relation = !relation_name.empty();
	auto result = absl::StrCat(columns ? "COLUMNS(" : "", has_relation ? SQLIdentifier::ToString(relation_name) : "",
	                           has_relation ? ".*" : "*");
	if (!exclude_list.empty()) {
		absl::StrAppend(&result, " EXCLUDE (",
		                absl::StrJoin(exclude_list, ", ",
		                              [](std::string *out, const auto &entry) { out->append(entry.ToString()); }),
		                ")");
	}
	if (!replace_list.empty()) {
		absl::StrAppend(&result, " REPLACE (",
		                absl::StrJoin(replace_list, ", ",
		                              [](std::string *out, const auto &entry) {
			                              absl::StrAppend(out, entry.second->ToString(), " AS ",
			                                              SQLIdentifier::ToString(entry.first));
		                              }),
		                ")");
	}
	if (!rename_list.empty()) {
		absl::StrAppend(&result, " RENAME (",
		                absl::StrJoin(rename_list, ", ",
		                              [](std::string *out, const auto &entry) {
			                              absl::StrAppend(out, entry.first.ToString(), " AS ",
			                                              SQLIdentifier::ToString(entry.second));
		                              }),
		                ")");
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

unique_ptr<ParsedExpression>
StarExpression::DeserializeStarExpression(Identifier &&relation_name, const identifier_set_t &exclude_list,
                                          identifier_map_t<unique_ptr<ParsedExpression>> &&replace_list, bool columns,
                                          unique_ptr<ParsedExpression> expr, bool unpacked,
                                          const qualified_column_set_t &qualified_exclude_list,
                                          qualified_column_map_t<Identifier> &&rename_list) {
	auto result = duckdb::unique_ptr<StarExpression>(new StarExpression(exclude_list, qualified_exclude_list));
	result->relation_name = std::move(relation_name);
	result->replace_list = std::move(replace_list);
	result->columns = columns;
	result->expr = std::move(expr);
	result->rename_list = std::move(rename_list);
	if (unpacked) {
		//! This was previously a member of StarExpression, but not anymore
		//! We wrap it into an OPERATOR_UNPACK instead
		vector<unique_ptr<ParsedExpression>> unpack_children;
		unpack_children.push_back(std::move(result));
		return make_uniq<OperatorExpression>(ExpressionType::OPERATOR_UNPACK, std::move(unpack_children));
	}
	return std::move(result);
}

StarExpression::StarExpression(const identifier_set_t &exclude_list_p, qualified_column_set_t qualified_set)
    : ParsedExpression(ExpressionType::STAR, ExpressionClass::STAR), exclude_list(std::move(qualified_set)) {
	for (auto &entry : exclude_list_p) {
		exclude_list.insert(QualifiedColumnName(Identifier(entry)));
	}
}

identifier_set_t StarExpression::SerializedExcludeList() const {
	// we serialize non-qualified elements in a separate list of only column names for backwards compatibility
	identifier_set_t result;
	for (auto &entry : exclude_list) {
		if (!entry.IsQualified()) {
			result.insert(entry.column);
		}
	}
	return result;
}

qualified_column_set_t StarExpression::SerializedQualifiedExcludeList() const {
	// we serialize only qualified elements in the qualified list for backwards compatibility
	qualified_column_set_t result;
	for (auto &entry : exclude_list) {
		if (entry.IsQualified()) {
			result.insert(entry);
		}
	}
	return result;
}

} // namespace duckdb
