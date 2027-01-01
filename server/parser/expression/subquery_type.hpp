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

//===--------------------------------------------------------------------===//
// Subquery Types
//===--------------------------------------------------------------------===//
enum class SubqueryType : uint8_t {
  INVALID = 0,
  SCALAR = 1,      // Regular scalar subquery
  EXISTS = 2,      // EXISTS (SELECT...)
  NOT_EXISTS = 3,  // NOT EXISTS(SELECT...)
  ANY = 4,         // x = ANY(SELECT...) OR x IN (SELECT...)
  ARRAY = 5,       // ARRAY(SELECT...)
};

}  // namespace duckdb
