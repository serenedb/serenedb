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

#include "server/planner/operator/materialized_cte.hpp"

#include <absl/strings/str_cat.h>

#include "server/planner/operator/cteref.hpp"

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

}  // namespace duckdb
