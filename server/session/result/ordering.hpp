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

//! How the consumer-visible chunk order is established
enum class ResultOrdering : uint8_t {
  //! No order guarantee: a parallel sink stores chunks as they arrive
  UNORDERED,
  //! Source order, preserved by sinking through a single thread
  SOURCE_ORDERED,
  //! Source order, restored from batch indexes under a parallel sink
  BATCH_INDEX_ORDERED,
};

}  // namespace duckdb
