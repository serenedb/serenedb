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

//! How long a result sink keeps what producers append. Left open by a streaming
//! request and settled by the consumer's first call: a fetch drains, a
//! materialize retains
enum class ResultLifetime : uint8_t {
  //! Not chosen yet: producers park their first chunk unconsumed until the
  //! consumer chooses
  UNDECIDED,
  //! Bounded buffer for single-consume streaming results
  DRAINING,
  //! Unbounded buffer for a retained / materialized result
  RETAINED,
};

}  // namespace duckdb
