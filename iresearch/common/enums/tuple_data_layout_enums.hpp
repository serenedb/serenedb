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

enum class TupleDataValidityType : uint8_t {
  CAN_HAVE_NULL_VALUES = 0,
  CANNOT_HAVE_NULL_VALUES = 1,
};

enum class TupleDataNestednessType : uint8_t {
  TOP_LEVEL_LAYOUT = 0,
  NESTED_STRUCT_LAYOUT = 1,
};

}  // namespace duckdb
