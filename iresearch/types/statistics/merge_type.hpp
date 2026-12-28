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

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

//! How two statistics objects are being merged.
//! MERGE_STATS: both sides represent disjoint data sets -- additive stats (e.g.
//! total_string_length) are summed. EXPAND_BOUNDS: one or both sides are
//! approximate bounds -- additive stats become unknown (has_X = false).
enum class StatsMergeType {
  MERGE_STATS = 0,
  EXPAND_BOUNDS = 1,
};

}  // namespace duckdb
