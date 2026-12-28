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
#include "iresearch/utils/helper.hpp"

namespace duckdb {

//! Whether or not a function can throw an error or not
enum class FunctionErrors : uint8_t {
  CANNOT_ERROR = 0,
  CAN_THROW_RUNTIME_ERROR = 1,
  HIDES_ARGUMENT_ERRORS = 2,
};

}  // namespace duckdb
