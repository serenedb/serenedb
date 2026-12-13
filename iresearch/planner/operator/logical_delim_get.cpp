#include "iresearch/planner/operator/logical_delim_get.hpp"

#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

vector<TableIndex> LogicalDelimGet::GetTableIndex() const {
	return vector<TableIndex> {table_index};
}

string LogicalDelimGet::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
