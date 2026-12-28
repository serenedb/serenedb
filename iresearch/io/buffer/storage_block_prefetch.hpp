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

enum class StorageBlockPrefetch : uint8_t {
  REMOTE_ONLY = 0,
  NEVER = 1,
  ALWAYS_PREFETCH = 2,
  DEBUG_FORCE_ALWAYS = 3,
};

}  // namespace duckdb
