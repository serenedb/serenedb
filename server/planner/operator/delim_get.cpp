#include "server/planner/operator/delim_get.hpp"

#include "server/database/config.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::vector<TableIndex> LogicalDelimGet::GetTableIndex() const {
	return std::vector<TableIndex> {table_index};
}

std::string LogicalDelimGet::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
