#include "iresearch/parser/expression/columnref_expression.hpp"

#include <absl/strings/str_join.h>

#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/planner/binding_alias.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

ColumnRefExpression::ColumnRefExpression() : ParsedExpression(ExpressionType::COLUMN_REF, ExpressionClass::COLUMN_REF) {
}

ColumnRefExpression::ColumnRefExpression(Identifier column_name, Identifier table_name)
    : ParsedExpression(ExpressionType::COLUMN_REF, ExpressionClass::COLUMN_REF) {
	D_ASSERT(!column_name.empty());
	if (!table_name.empty()) {
		column_names.reserve(2);
		column_names.push_back(std::move(table_name));
	}
	column_names.push_back(std::move(column_name));
}

ColumnRefExpression::ColumnRefExpression(Identifier column_name, const BindingAlias &alias)
    : ParsedExpression(ExpressionType::COLUMN_REF, ExpressionClass::COLUMN_REF) {
	if (alias.IsSet()) {
		if (!alias.GetCatalog().empty()) {
			column_names.emplace_back(alias.GetCatalog());
		}
		if (!alias.GetSchema().empty()) {
			column_names.emplace_back(alias.GetSchema());
		}
		column_names.emplace_back(alias.GetAlias());
	}
	column_names.emplace_back(std::move(column_name));
}

ColumnRefExpression::ColumnRefExpression(Identifier column_name)
    : ColumnRefExpression(std::move(column_name), Identifier()) {
}

ColumnRefExpression::ColumnRefExpression(std::vector<Identifier> column_names_p)
    : ParsedExpression(ExpressionType::COLUMN_REF, ExpressionClass::COLUMN_REF),
      column_names(std::move(column_names_p)) {
#ifdef DEBUG
	for (auto &col_name : column_names) {
		D_ASSERT(!col_name.empty());
	}
#endif
}

std::unique_ptr<ColumnRefExpression> ColumnRefExpression::MacroArgument(Identifier column_name) {
	auto result = std::make_unique<ColumnRefExpression>(std::move(column_name));
	result->macro_argument = true;
	return result;
}

std::unique_ptr<ColumnRefExpression> ColumnRefExpression::MacroArgument(Identifier column_name, Identifier table_name) {
	auto result = std::make_unique<ColumnRefExpression>(std::move(column_name), std::move(table_name));
	result->macro_argument = true;
	return result;
}

std::unique_ptr<ColumnRefExpression> ColumnRefExpression::RowMarker(std::vector<Identifier> names) {
	auto result = std::make_unique<ColumnRefExpression>(std::move(names));
	result->row_marker = true;
	return result;
}

bool ColumnRefExpression::IsQualified() const {
	return column_names.size() > 1;
}

const Identifier &ColumnRefExpression::GetColumnName() const {
	D_ASSERT(!column_names.empty());
	// the column name is always the last component
	return column_names.back();
}

Identifier ColumnRefExpression::GetName() const {
	return !alias.empty() ? alias : column_names.back();
}

std::string ColumnRefExpression::ToString() const {
	return absl::StrJoin(column_names, ".", SQLIdentifierFormatter());
}

} // namespace duckdb
