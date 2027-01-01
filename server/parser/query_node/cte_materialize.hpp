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

enum class CTEMaterialize : uint8_t {
  CTE_MATERIALIZE_DEFAULT = 1, /* no option specified */
  CTE_MATERIALIZE_ALWAYS = 2,  /* MATERIALIZED */
  CTE_MATERIALIZE_NEVER = 3,   /* NOT MATERIALIZED */
};

}  // namespace duckdb
