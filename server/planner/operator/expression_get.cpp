#include "server/planner/operator/expression_get.hpp"

#include "server/database/config.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::vector<TableIndex> LogicalExpressionGet::GetTableIndex() const {
	return std::vector<TableIndex> {table_index};
}

std::string LogicalExpressionGet::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
