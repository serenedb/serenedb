#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

ColumnBinding::ColumnBinding() {
}
ColumnBinding::ColumnBinding(TableIndex table, ProjectionIndex column) : table_index(table), column_index(column) {
}

std::string ColumnBinding::ToString() const {
	return absl::StrCat("#[", table_index.index, ".", column_index.GetIndex(), "]");
}

bool ColumnBinding::operator==(const ColumnBinding &rhs) const {
	return table_index == rhs.table_index && column_index == rhs.column_index;
}

bool ColumnBinding::operator!=(const ColumnBinding &rhs) const {
	return !(*this == rhs);
}
ProjectionIndex ColumnBinding::PushExpression(std::vector<std::unique_ptr<Expression>> &expressions,
                                              std::unique_ptr<Expression> new_expr) {
	if (!new_expr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No expression to push"));
	}
	auto result_idx = expressions.size();
	expressions.push_back(std::move(new_expr));
	return ProjectionIndex(result_idx);
}

} // namespace duckdb
