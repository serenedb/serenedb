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

//===----
enum class AggregateHandling : uint8_t {
  STANDARD_HANDLING,      // standard handling as in the SELECT clause
  NO_AGGREGATES_ALLOWED,  // no aggregates allowed: any aggregates in this node
                          // will result in an error
  FORCE_AGGREGATES,  // force aggregates: any non-aggregate select list entry
                     // will become a GROUP
};

const char* ToString(AggregateHandling value);

}  // namespace duckdb
