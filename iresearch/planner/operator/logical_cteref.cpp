#include "iresearch/planner/operator/logical_cteref.hpp"

#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

InsertionOrderPreservingMap<std::string> LogicalCTERef::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["CTE Index"] = absl::StrCat(cte_index.index);
	SetParamsEstimatedCardinality(result);
	return result;
}

std::vector<TableIndex> LogicalCTERef::GetTableIndex() const {
	return std::vector<TableIndex> {table_index};
}

std::string LogicalCTERef::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
