////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/planner/operator/logical_materialized_cte.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/planner/operator/logical_cteref.hpp"

namespace duckdb {

bool CTEFilterDependency::MatchesConsumers(
  const std::vector<std::reference_wrapper<LogicalCTERef>>& references) const {
  if (references.size() != 2) {
    return false;
  }
  idx_t row_scans = 0;
  idx_t domain_scans = 0;
  for (auto& ref : references) {
    row_scans += ref.get().table_index == row_scan;
    domain_scans += ref.get().table_index == domain_scan;
  }
  return row_scans == 1 && domain_scans == 1;
}

InsertionOrderPreservingMap<std::string>
LogicalMaterializedCTE::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["CTE Name"] = ctename.GetIdentifierName();
  result["Table Index"] = absl::StrCat(table_index.index);
  SetParamsEstimatedCardinality(result);
  return result;
}

std::vector<TableIndex> LogicalMaterializedCTE::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

}  // namespace duckdb
