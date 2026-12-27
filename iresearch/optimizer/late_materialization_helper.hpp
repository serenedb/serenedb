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

#pragma once

#include <span>

#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"

namespace duckdb {

struct LateMaterializationHelper {
  static std::unique_ptr<LogicalGet> CreateLHSGet(const LogicalGet& rhs,
                                                  Binder& binder);
  static std::vector<ProjectionIndex> GetOrInsertRowIds(
    LogicalGet& get, std::span<const column_t> row_id_column_ids,
    std::span<const TableColumn> row_id_columns);
};

}  // namespace duckdb
