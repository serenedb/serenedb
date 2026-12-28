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

enum class DebugVerificationMode : uint8_t {
  DEFAULT,
  NONE,
  VERIFY_VECTORS,
  VERIFY_SERIALIZATION,
  VERIFY_FUNCTIONS,
  VERIFY_COMPRESSION,
};

}  // namespace duckdb
