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

#include <vector>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class CopyOverwriteMode : uint8_t {
  COPY_ERROR_ON_CONFLICT = 0,
  COPY_OVERWRITE = 1,
  COPY_OVERWRITE_OR_IGNORE = 2,
  COPY_APPEND = 3,
};

}  // namespace duckdb
