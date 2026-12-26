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

//===--------------------------------------------------------------------===//
// Join Reference Types
//===--------------------------------------------------------------------===//
enum class JoinRefType : uint8_t {
  REGULAR,     // Explicit conditions
  NATURAL,     // Implied conditions
  CROSS,       // No condition
  POSITIONAL,  // Positional condition
  ASOF,        // AsOf conditions
  DEPENDENT,   // Dependent join conditions
  NEAREST,     // Nearest-neighbour (top-k per left row) conditions
};

const char* ToString(JoinRefType value);

}  // namespace duckdb
