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

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"

namespace duckdb {

struct UnpivotNameValues {
  std::vector<Identifier> unpivot_names;
  PivotColumn column;
};

}  // namespace duckdb
