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

enum class WindowAggregationMode : uint32_t {
  //! Use the window aggregate API if available
  WINDOW = 0,
  //! Don't use window, but use combine if available
  COMBINE,
  //! Don't use combine or window (compute each frame separately)
  SEPARATE,
};

}  // namespace duckdb
