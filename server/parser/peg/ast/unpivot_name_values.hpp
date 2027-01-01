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

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/tableref/pivot.hpp"

namespace duckdb {

struct UnpivotNameValues {
  std::vector<Identifier> unpivot_names;
  PivotColumn column;
};

}  // namespace duckdb
