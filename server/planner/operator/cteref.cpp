////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/operator/cteref.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"

namespace duckdb {

InsertionOrderPreservingMap<std::string> LogicalCTERef::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["CTE Index"] = absl::StrCat(cte_index.index);
  SetParamsEstimatedCardinality(result);
  return result;
}

std::vector<TableIndex> LogicalCTERef::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalCTERef::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

}  // namespace duckdb
