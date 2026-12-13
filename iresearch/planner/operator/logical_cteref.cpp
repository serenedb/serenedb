#include "iresearch/planner/operator/logical_cteref.hpp"

#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

InsertionOrderPreservingMap<string> LogicalCTERef::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["CTE Index"] = absl::StrCat(cte_index.index);
	SetParamsEstimatedCardinality(result);
	return result;
}

vector<TableIndex> LogicalCTERef::GetTableIndex() const {
	return vector<TableIndex> {table_index};
}

string LogicalCTERef::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
	}
#endif
	return LogicalOperator::GetName();
}

} // namespace duckdb
