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

#include "iresearch/common/common.hpp"

namespace duckdb {

enum class CollationType {
  ALL_COLLATIONS,
  COMBINABLE_COLLATIONS,
  EQUALITY_COLLATIONS,
  DISTINCT_COLLATIONS,
  SORT_KEY_COLLATIONS,
};

}  // namespace duckdb
