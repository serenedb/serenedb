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

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

struct SortProjectionColumn {
  bool is_payload;
  idx_t layout_col_idx;
  idx_t output_col_idx;
};

}  // namespace duckdb
