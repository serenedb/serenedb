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

#include "iresearch/common/constants.hpp"

namespace duckdb {

enum class CacheValidationMode : uint8_t {
  // Validate all cache entries, default option.
  VALIDATE_ALL = 0,
  // Validate only remote cache entries.
  VALIDATE_REMOTE = 1,
  // Disable cache validation.
  NO_VALIDATION = 2,
};

}  // namespace duckdb
