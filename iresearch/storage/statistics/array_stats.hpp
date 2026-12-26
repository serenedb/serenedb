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

#include "iresearch/storage/statistics/list_stats.hpp"

namespace duckdb {

struct ArrayStats : ElementStats<ArrayType> {
  static void Verify(const BaseStatistics& stats, const Vector& vector,
                     const SelectionVector& sel, idx_t count);
};

}  // namespace duckdb
