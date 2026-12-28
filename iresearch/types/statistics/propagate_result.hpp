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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class FilterPropagateResult : uint8_t {
  NO_PRUNING_POSSIBLE = 0,
  FILTER_ALWAYS_TRUE = 1,
  FILTER_ALWAYS_FALSE = 2,
  FILTER_TRUE_OR_NULL = 3,
  FILTER_FALSE_OR_NULL = 4,
};

}  // namespace duckdb
