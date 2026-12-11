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
    : ColumnRefExpression(table_name.empty() ? vector<Identifier> {std::move(column_name)}
                                             : vector<Identifier> {std::move(table_name), std::move(column_name)}) {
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
    : ColumnRefExpression(vector<Identifier> {std::move(column_name)}) {
}

ColumnRefExpression::ColumnRefExpression(vector<Identifier> column_names_p)
    : ParsedExpression(ExpressionType::COLUMN_REF, ExpressionClass::COLUMN_REF) {
	column_names.reserve(column_names_p.size());
	for (auto &col_name : column_names_p) {
		column_names.emplace_back(std::move(col_name));
	}
#ifdef DEBUG
	for (auto &col_name : column_names) {
		D_ASSERT(!col_name.empty());
	}
#endif
}

unique_ptr<ColumnRefExpression> ColumnRefExpression::MacroArgument(Identifier column_name) {
	auto result = make_uniq<ColumnRefExpression>(std::move(column_name));
	result->macro_argument = true;
	return result;
}

unique_ptr<ColumnRefExpression> ColumnRefExpression::MacroArgument(Identifier column_name, Identifier table_name) {
	auto result = make_uniq<ColumnRefExpression>(std::move(column_name), std::move(table_name));
	result->macro_argument = true;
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

string ColumnRefExpression::ToString() const {
	return absl::StrJoin(column_names, ".", [](std::string *out, const Identifier &name) {
		out->append(SQLIdentifier::ToString(name));
	});
}

} // namespace duckdb
