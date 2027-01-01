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

namespace duckdb {

std::vector<Identifier> LogicalCTERef::GenerateColumnNames(
  std::string_view prefix, idx_t column_count) {
  std::vector<Identifier> result;
  result.reserve(column_count);
  for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
    result.emplace_back(absl::StrCat(prefix, "_", col_idx));
  }
  return result;
}

InsertionOrderPreservingMap<std::string> LogicalCTERef::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["CTE Index"] = absl::StrCat(cte_index.index);
  SetParamsEstimatedCardinality(result);
  return result;
}

}  // namespace duckdb
