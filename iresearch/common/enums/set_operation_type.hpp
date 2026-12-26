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

enum class SetOperationType : uint8_t {
  NONE = 0,
  UNION = 1,
  EXCEPT = 2,
  INTERSECT = 3,
  UNION_BY_NAME = 4,
};

}  // namespace duckdb
