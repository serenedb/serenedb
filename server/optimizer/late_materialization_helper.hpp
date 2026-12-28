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

#pragma once

#include "server/planner/binder.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {

struct LateMaterializationHelper {
  static std::unique_ptr<LogicalGet> CreateLHSGet(const LogicalGet& rhs,
                                                  Binder& binder);
  static std::vector<ProjectionIndex> GetOrInsertRowIds(
    LogicalGet& get, const std::vector<column_t>& row_id_column_ids,
    const std::vector<TableColumn>& row_id_columns);
};

}  // namespace duckdb
