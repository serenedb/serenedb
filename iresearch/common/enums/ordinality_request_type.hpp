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

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

enum class OrdinalityType : uint8_t {
  WITHOUT_ORDINALITY = 0,
  WITH_ORDINALITY = 1,
};

}  // namespace duckdb
